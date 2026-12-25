package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;

import com.google.protobuf.UnknownFieldSet;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRouteFence;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceSpotFollow;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.SpotRouteFence;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;

import zlink.framework.service.v1.ServiceWireV1;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkJavaInstanceSpotFollowTest {
    @Test
    void readyOneWayFollowsCommittedRouteWithOriginalSender() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.install(fixture.oldFence(), fixture.newFence());
            fixture.send(fixture.oldRoute);
            var expected =
                    new Delivery(
                            fixture.caller.routingId(),
                            fixture.caller.lifecycleGeneration(),
                            "origin",
                            false,
                            0,
                            0,
                            Map.of("trace", "original"),
                            "payload");
            assertEquals(
                    expected,
                    fixture.deliveries.poll(2, TimeUnit.SECONDS),
                    () ->
                            "Ready one-way did not reach the target; previous-owner drops="
                                    + fixture.oldDiagnostics.reportedCount());
            fixture.send(fixture.oldRoute);
            assertEquals(expected, fixture.deliveries.poll(2, TimeUnit.SECONDS));
            fixture.assertNoMoreDeliveries();
            assertEquals(0, fixture.notices.get());
            assertEquals(0, fixture.oldDiagnostics.reportedCount());
            assertEquals(0, fixture.targetDiagnostics.reportedCount());
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void missingRouteDropsOnce(boolean followed) throws Exception {
        try (var fixture = new Fixture()) {
            if (followed) fixture.sendFollow(fixture.caller, fixture.oldFence(), 1);
            else fixture.send(fixture.oldRoute);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiredRouteDropsOnce(boolean followed) throws Exception {
        try (var fixture = new Fixture()) {
            fixture.previous
                    .spotNode()
                    .installRelocationSpotForward(
                            fixture.oldFence(), fixture.newFence(), Duration.ofNanos(1));
            if (followed) fixture.sendFollow(fixture.caller, fixture.oldFence(), 1);
            else fixture.send(fixture.oldRoute);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @Test
    void stagedRouteDropsOnce() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.previous
                    .spotNode()
                    .stageRelocationSpotForward(fixture.oldFence(), fixture.newFence());
            fixture.send(fixture.oldRoute);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @Test
    void loopWithoutAnExactNextFenceDropsOnce() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.install(fixture.oldFence(), fixture.newFence());
            var returned = fence(route(fixture.previous, 7, 13, 3));
            fixture.target
                    .spotNode()
                    .installRelocationSpotForward(
                            fixture.newFence(), returned, Duration.ofMinutes(1));
            fixture.send(fixture.oldRoute);
            fixture.assertDrop(fixture.oldDiagnostics);
            assertEquals(0, fixture.notices.get());
        }
    }

    @Test
    void exhaustedHopDropsOnceAtAnIntermediateOwner() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.install(fixture.oldFence(), fixture.newFence());
            fixture.sendFollow(fixture.caller, fixture.oldFence(), 8);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @Test
    void peerGenerationMismatchDropsOnceAtThePreviousOwner() throws Exception {
        try (var fixture = new Fixture()) {
            var target = fixture.newFence();
            fixture.install(
                    fixture.oldFence(),
                    new SpotRouteFence(
                            target.spotId(),
                            target.spotGeneration(),
                            target.targetNodeRid(),
                            target.targetNodeGeneration() ^ Long.MIN_VALUE,
                            target.authorityOwnerGeneration(),
                            target.ownerLeaseGeneration()));
            fixture.send(fixture.oldRoute);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @Test
    void exactTargetFenceRejectsAnEarlierIncarnation() throws Exception {
        try (var fixture = new Fixture()) {
            var target = fixture.newFence();
            fixture.sendFollow(
                    fixture.previous,
                    new SpotRouteFence(
                            target.spotId(),
                            target.spotGeneration() - 1,
                            target.targetNodeRid(),
                            target.targetNodeGeneration(),
                            target.authorityOwnerGeneration(),
                            target.ownerLeaseGeneration()),
                    1);
            fixture.assertDrop(fixture.targetDiagnostics);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {0, 9, 56, 255})
    void invalidFollowWireRecordIsAProtocolError(int value) throws Exception {
        try (var fixture = new Fixture()) {
            var valid = fixture.followFrames(fixture.oldFence(), 1);
            var record = ZLinkServiceM6AWireCodec.parseRecord(ByteBuffer.wrap(valid.getFirst()));
            byte[] head;
            if (value < 56) {
                assertEquals(1, record.getInstanceSpotFollow().getMessageFollowHopCount());
                var invalid =
                        record.toBuilder()
                                .setInstanceSpotFollow(
                                        record.getInstanceSpotFollow().toBuilder()
                                                .setMessageFollowHopCount(value))
                                .build();
                head = invalid.toByteArray();
                var failure =
                        assertThrows(
                                IllegalArgumentException.class,
                                () ->
                                        ZLinkServiceM6AWireCodec.validatePayload(
                                                invalid,
                                                ZLinkServiceM6AWireCodec.serviceBytes(valid)
                                                        .payload()
                                                        .remaining(),
                                                ServiceWireValidator.NO_CONTEXT));
                assertEquals(true, failure.getMessage().contains("messageFollowHopCount"));
            } else {
                var reserved =
                        UnknownFieldSet.newBuilder()
                                .addField(
                                        value,
                                        UnknownFieldSet.Field.newBuilder()
                                                .addLengthDelimited(
                                                        record.getInstanceSpotFollow()
                                                                .toByteString())
                                                .build())
                                .build();
                head =
                        ServiceWireV1.ServiceRecord.newBuilder()
                                .setUnknownFields(reserved)
                                .build()
                                .toByteArray();
            }
            var frames =
                    List.of(
                            systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(
                                    head,
                                    com.google.protobuf.ByteString.copyFrom(
                                                    ZLinkServiceM6AWireCodec.serviceBytes(valid)
                                                            .payload())
                                            .toByteArray()));
            var records = new LinkedBlockingQueue<LogRecord>();
            var logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
            var handler =
                    new Handler() {
                        @Override
                        public void publish(LogRecord record) {
                            if (record.getMessage().startsWith("ProtocolError")
                                    && fixture.caller
                                            .routingId()
                                            .equals(record.getParameters()[0])) {
                                records.add(record);
                            }
                        }

                        @Override
                        public void flush() {}

                        @Override
                        public void close() {}
                    };
            logger.addHandler(handler);
            try {
                fixture.sendFrames(fixture.caller, fixture.oldFence(), frames);
                assertNotNull(records.poll(2, TimeUnit.SECONDS));
                fixture.assertNoMoreDeliveries();
                assertNull(records.poll());
            } finally {
                logger.removeHandler(handler);
            }
        }
    }

    @Test
    void relocatedInstanceSpotForwardsOnceWithOriginalSender() throws Exception {
        runRelocatedUnregisteredInstanceSpot(true);
    }

    @Test
    void relocatedInstanceSpotWithoutRouteDropsAndDiagnosesOnce() throws Exception {
        runRelocatedUnregisteredInstanceSpot(false);
    }

    private static void runRelocatedUnregisteredInstanceSpot(boolean hasRoute) throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var hookCalls = new AtomicInteger();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> CompletableFuture.completedFuture(null));
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    sourceRid, sourceGen, "caller-owner", 1))));
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            oldSpots.registerInstanceSpotType(
                    "room",
                    (type, route, spot) -> {
                        hookCalls.incrementAndGet();
                        if (hasRoute) {
                            fixture.install(fixture.oldFence(), fixture.newFence());
                        }
                        return CompletableFuture.failedFuture(
                                new systems.zlink.framework.execution.ZLinkSerialExecutionQueue
                                        .RelocatedOwnerException());
                    });
            fixture.send(fixture.oldRoute);
            if (hasRoute) {
                var expected =
                        new Delivery(
                                fixture.caller.routingId(),
                                fixture.caller.lifecycleGeneration(),
                                "origin",
                                false,
                                0,
                                0,
                                Map.of("trace", "original"),
                                "payload");
                assertEquals(expected, fixture.deliveries.poll(2, TimeUnit.SECONDS));
                fixture.assertNoMoreDeliveries();
            } else {
                fixture.assertDrop(fixture.oldDiagnostics);
            }
            assertEquals(1, hookCalls.get());
        }
    }

    @Test
    void readyOneWayWaitingForAuthorityReadForwardsOnceWhenSpotRelocates() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    sourceRid, sourceGen, "caller-owner", 1))));
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            fixture.send(fixture.oldRoute);
            readEntered.get(2, TimeUnit.SECONDS);
            oldSpots.forgetInstanceSpotAuthority(fixture.oldRoute);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(null);
            var expected =
                    new Delivery(
                            fixture.caller.routingId(),
                            fixture.caller.lifecycleGeneration(),
                            "origin",
                            false,
                            0,
                            0,
                            Map.of("trace", "original"),
                            "payload");
            assertEquals(expected, fixture.deliveries.poll(2, TimeUnit.SECONDS));
            fixture.assertNoMoreDeliveries();
            assertEquals(0, fixture.oldDiagnostics.reportedCount());
        }
    }

    @Test
    void readyOneWayWithOwnerFenceRefusalVerifiesSenderAndForwardsOnce() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var senderChecks = new AtomicInteger();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) -> {
                        senderChecks.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                java.util.Optional.of(
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                sourceRid, sourceGen, "caller-owner", 1)));
                    });
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            fixture.send(fixture.oldRoute);
            readEntered.get(2, TimeUnit.SECONDS);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(
                    systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                            .ownerFenceRefusal("Spot owner fence has changed: spot"));
            var expected =
                    new Delivery(
                            fixture.caller.routingId(),
                            fixture.caller.lifecycleGeneration(),
                            "origin",
                            false,
                            0,
                            0,
                            Map.of("trace", "original"),
                            "payload");
            assertEquals(expected, fixture.deliveries.poll(2, TimeUnit.SECONDS));
            fixture.assertNoMoreDeliveries();
            assertEquals(1, senderChecks.get());
            assertEquals(0, fixture.oldDiagnostics.reportedCount());
        }
    }

    @Test
    void readyOneWayWithOwnerFenceRefusalAndInvalidSenderDoesNotForward() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var senderChecks = new AtomicInteger();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) -> {
                        senderChecks.incrementAndGet();
                        return CompletableFuture.completedFuture(java.util.Optional.empty());
                    });
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            fixture.send(fixture.oldRoute);
            readEntered.get(2, TimeUnit.SECONDS);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(
                    systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                            .ownerFenceRefusal("Spot owner fence has changed: spot"));
            fixture.assertDrop(fixture.oldDiagnostics);
            assertEquals(1, senderChecks.get());
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"SHUTTING_DOWN", "NOT_FOUND", "INVALID_OPERATION", "PLAIN_UNAVAILABLE"})
    void readyOneWayWithNonOwnerFenceRefusalDoesNotForward(String kindName) throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var senderChecks = new AtomicInteger();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            RuntimeException refusal =
                    switch (kindName) {
                        case "SHUTTING_DOWN" ->
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                "Spot runtime is draining");
                        case "NOT_FOUND" ->
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                                "Spot is not available");
                        case "INVALID_OPERATION" ->
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                                                "Instance Spot is behind the requested generation");
                        default ->
                                systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                                        .framework(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Spot activation is unavailable");
                    };
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) -> {
                        senderChecks.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                java.util.Optional.of(
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                sourceRid, sourceGen, "caller-owner", 1)));
                    });
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            fixture.send(fixture.oldRoute);
            readEntered.get(2, TimeUnit.SECONDS);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(refusal);
            fixture.assertDrop(fixture.oldDiagnostics);
            assertEquals(0, senderChecks.get());
        }
    }

    @Test
    void readyRequestWithOwnerFenceRefusalDoesNotForward() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var senderChecks = new AtomicInteger();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) -> {
                        senderChecks.incrementAndGet();
                        return CompletableFuture.completedFuture(
                                java.util.Optional.of(
                                        new systems.zlink.framework.runtime.internal.backend
                                                .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                sourceRid, sourceGen, "caller-owner", 1)));
                    });
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            var failureFuture = new CompletableFuture<Throwable>();
            try (var packet = Message.from("Packet");
                    var data = Message.from("payload")) {
                var header =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                fixture.oldRoute,
                                true,
                                fixture.caller.lifecycleGeneration(),
                                fixture.caller.routingId(),
                                "origin",
                                true,
                                1,
                                2,
                                3L);
                var metadata = ZLinkApplicationMetadata.copyOf(Map.of("trace", "original"));
                oldSpots.enqueueRemoteInstanceSpot(
                        fixture.caller.routingId(),
                        header,
                        metadata.frame(),
                        List.of(packet.copy(), data.copy()),
                        null,
                        replies -> replies.forEach(Message::close),
                        failureFuture::complete);
            }
            readEntered.get(2, TimeUnit.SECONDS);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(
                    systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin
                            .ownerFenceRefusal("Spot owner fence has changed: spot"));
            assertNotNull(failureFuture.get(2, TimeUnit.SECONDS));
            fixture.assertNoMoreDeliveries();
            assertEquals(0, senderChecks.get());
        }
    }

    @Test
    void clearStagedRelocationSpotForwardOnlyRemovesMatchingTarget() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var otherTarget = fence(route(fixture.caller, 7, 15, 4));
            oldSpots.stageRelocationSpotForward(fixture.oldFence(), fixture.newFence());
            ZLinkJavaRawSpotNodeTestAccess.clearStagedRelocationSpotForward(
                    oldSpots, fixture.oldFence(), otherTarget);
            assertThrows(
                    IllegalStateException.class,
                    () -> oldSpots.stageRelocationSpotForward(fixture.oldFence(), otherTarget),
                    "clearing a different target must keep this attempt's staged forward");
            ZLinkJavaRawSpotNodeTestAccess.clearStagedRelocationSpotForward(
                    oldSpots, fixture.oldFence(), fixture.newFence());
            oldSpots.stageRelocationSpotForward(fixture.oldFence(), otherTarget);
        }
    }

    @Test
    void readyOneWayWaitingForAuthorityReadWithInvalidSenderDoesNotForward() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) ->
                            CompletableFuture.completedFuture(java.util.Optional.empty()));
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            fixture.send(fixture.oldRoute);
            readEntered.get(2, TimeUnit.SECONDS);
            oldSpots.forgetInstanceSpotAuthority(fixture.oldRoute);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(null);
            fixture.assertDrop(fixture.oldDiagnostics);
        }
    }

    @ParameterizedTest
    @ValueSource(ints = {7, 8})
    void followedOneWayRejectedAtAdmissionPreservesHopCount(int incomingHop) throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var hookCalls = new AtomicInteger();
            var receivedHops = new java.util.concurrent.CopyOnWriteArrayList<Integer>();
            ZLinkJavaRawMeshNodeTestAccess.observeInstanceSpotFollowHop(
                    fixture.target, receivedHops::add);
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> CompletableFuture.completedFuture(null));
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    sourceRid, sourceGen, "caller-owner", 1))));
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            oldSpots.registerInstanceSpotType(
                    "room",
                    (type, route, spot) -> {
                        hookCalls.incrementAndGet();
                        fixture.install(fixture.oldFence(), fixture.newFence());
                        return CompletableFuture.failedFuture(
                                new systems.zlink.framework.execution.ZLinkSerialExecutionQueue
                                        .RelocatedOwnerException());
                    });
            fixture.sendFollow(fixture.caller, fixture.oldFence(), incomingHop);
            if (incomingHop == 8) {
                fixture.assertDrop(fixture.oldDiagnostics);
                assertEquals(List.of(1), receivedHops);
            } else {
                var delivered = fixture.deliveries.poll(2, TimeUnit.SECONDS);
                assertNotNull(delivered);
                assertEquals(fixture.caller.routingId(), delivered.sender());
                assertEquals(fixture.caller.lifecycleGeneration(), delivered.senderGeneration());
                assertEquals(List.of(8), receivedHops);
                assertEquals(0, fixture.oldDiagnostics.reportedCount());
            }
            assertEquals(1, hookCalls.get());
        }
    }

    @Test
    void expiredHigherGenerationForwardIsIgnoredForUnknownFenceLookup() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var higherOldFence = fence(route(fixture.previous, 9, 11, 3));
            var targetFence = fence(route(fixture.target, 9, 12, 5));
            ZLinkJavaRawSpotNodeTestAccess.putExpiredSpotForward(
                    oldSpots, higherOldFence, targetFence);
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ZLinkJavaRawSpotNodeTestAccess.spotForwardRejection(oldSpots, higherOldFence));
            assertNull(
                    ZLinkJavaRawSpotNodeTestAccess.spotForwardRejection(
                            oldSpots, fixture.oldFence()));
        }
    }

    @Test
    void readyRequestWaitingForAuthorityReadDoesNotForwardWhenSpotRelocates() throws Exception {
        try (var fixture = new Fixture()) {
            var oldSpots = (ZLinkJavaRawSpotNode) fixture.previous.spotNode();
            var readEntered = new CompletableFuture<Void>();
            var releaseRead = new CompletableFuture<RuntimeException>();
            oldSpots.setSpotAdmissionResolver(
                    (id, gen, intent, present, route) -> {
                        readEntered.complete(null);
                        return releaseRead;
                    });
            fixture.previous.setPeerAuthorityResolver(
                    (mesh, sourceRid, sourceGen) ->
                            CompletableFuture.completedFuture(
                                    java.util.Optional.of(
                                            new systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    sourceRid, sourceGen, "caller-owner", 1))));
            oldSpots.registerInstanceSpotAuthority("room", fixture.oldRoute);
            var replyFuture = new CompletableFuture<List<Message>>();
            var failureFuture = new CompletableFuture<Throwable>();
            try (var packet = Message.from("Packet");
                    var data = Message.from("payload")) {
                var header =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                fixture.oldRoute,
                                true,
                                fixture.caller.lifecycleGeneration(),
                                fixture.caller.routingId(),
                                "origin",
                                true,
                                1,
                                2,
                                3L);
                var metadata = ZLinkApplicationMetadata.copyOf(Map.of("trace", "original"));
                oldSpots.enqueueRemoteInstanceSpot(
                        fixture.caller.routingId(),
                        header,
                        metadata.frame(),
                        List.of(packet.copy(), data.copy()),
                        null,
                        replies -> {
                            replyFuture.complete(replies);
                            replies.forEach(Message::close);
                        },
                        failureFuture::complete);
            }
            readEntered.get(2, TimeUnit.SECONDS);
            oldSpots.forgetInstanceSpotAuthority(fixture.oldRoute);
            fixture.install(fixture.oldFence(), fixture.newFence());
            releaseRead.complete(null);
            assertNotNull(failureFuture.get(2, TimeUnit.SECONDS));
            fixture.assertNoMoreDeliveries();
        }
    }

    private static final class Fixture implements AutoCloseable {
        final Context context = Zlink.createContext();
        final ZLinkJavaRawMeshNode caller = node(context, "caller");
        final ZLinkJavaRawMeshNode previous = node(context, "previous");
        final ZLinkJavaRawMeshNode target = node(context, "target");
        final ZLinkDispatchErrorReporter oldDiagnostics = reporter();
        final ZLinkDispatchErrorReporter targetDiagnostics = reporter();
        final AtomicInteger notices = new AtomicInteger();
        final LinkedBlockingQueue<Delivery> deliveries = new LinkedBlockingQueue<>();
        final InstanceRouteFence oldRoute;
        final InstanceRouteFence newRoute;
        final InstanceRouteFence markerRoute;

        Fixture() throws Exception {
            previous.start();
            target.start();
            caller.start();
            caller.setMessageFollowHandler((sender, notice) -> notices.incrementAndGet());
            previous.setDispatchErrorReporter(oldDiagnostics);
            target.setDispatchErrorReporter(targetDiagnostics);
            previous.spotNode()
                    .setSpotAdmissionResolver(
                            (id, generation, intent, present, route) ->
                                    CompletableFuture.completedFuture(
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "previous owner lost authority")));
            oldRoute = route(previous, 7, 11, 3);
            newRoute = route(target, 7, 12, 5);
            markerRoute =
                    new InstanceRouteFence(
                            target.routingId(),
                            target.lifecycleGeneration(),
                            "marker",
                            99,
                            "owner",
                            1,
                            1,
                            "store");
            var spots = (ZLinkJavaRawSpotNode) target.spotNode();
            spots.registerInstanceSpotAuthority("room", newRoute);
            spots.registerInstanceSpotAuthority("room", markerRoute);
            spots.registerInstanceSpotType(
                    "room",
                    (type, route, spot) -> {
                        spot.onDispatchEvent(
                                new ZLinkInternalAsyncSpotDispatchHandler() {
                                    @Override
                                    public CompletionStage<Void> handleAsync(
                                            ZLinkBackendSpotDispatchInfo info) {
                                        return CompletableFuture.completedFuture(null);
                                    }

                                    @Override
                                    public CompletionStage<Void> handleRoute(
                                            ZLinkBackendReceived received,
                                            CompletableFuture<Void> admission) {
                                        try (received) {
                                            var header = received.activationMessage().orElseThrow();
                                            deliveries.add(
                                                    new Delivery(
                                                            received.routingId().orElseThrow(),
                                                            header.sourceNodeGeneration(),
                                                            received.spotId().orElse(null),
                                                            received.isRequest(),
                                                            header.operationHigh(),
                                                            header.operationLow(),
                                                            ZLinkApplicationMetadata.values(
                                                                    received.applicationMetadata()),
                                                            received.parts()
                                                                    .getLast()
                                                                    .toUtf8String()));
                                            return CompletableFuture.completedFuture(null);
                                        }
                                    }
                                });
                        return CompletableFuture.completedFuture(null);
                    });
            previous.connectPeer(target.status().localEndpoint(), target.routingId());
            caller.connectPeer(previous.status().localEndpoint(), previous.routingId());
            await(
                    () ->
                            admitted(caller, previous)
                                    && admitted(previous, caller)
                                    && admitted(previous, target)
                                    && admitted(target, previous));
        }

        SpotRouteFence oldFence() {
            return fence(oldRoute);
        }

        SpotRouteFence newFence() {
            return fence(newRoute);
        }

        void install(SpotRouteFence source, SpotRouteFence destination) {
            previous.spotNode()
                    .installRelocationSpotForward(source, destination, Duration.ofMinutes(1));
        }

        void send(InstanceRouteFence route) throws Exception {
            try (var packet = Message.from("Packet");
                    var data = Message.from("payload")) {
                var metadata = ZLinkApplicationMetadata.copyOf(Map.of("trace", "original"));
                caller.sendInstanceSpot(
                                route, "room", "origin", metadata.frame(), List.of(packet, data))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
        }

        List<byte[]> followFrames(SpotRouteFence fence, int hop) {
            try (var packet = Message.from("Packet");
                    var data = Message.from("payload")) {
                return ZLinkJavaRawMeshNodeTestAccess.instanceSpotFollowFrames(
                        new InstanceSpotFollow(
                                caller.lifecycleGeneration(),
                                caller.routingId(),
                                null,
                                hop - 1,
                                oldFence()),
                        fence,
                        List.of(packet, data));
            }
        }

        void sendFollow(ZLinkJavaRawMeshNode sender, SpotRouteFence fence, int hop)
                throws Exception {
            sendFrames(sender, fence, followFrames(fence, hop));
        }

        void sendMarker() throws Exception {
            try (var packet = Message.from("Packet");
                    var data = Message.from("marker")) {
                var targetMarkerFence = fence(markerRoute);
                var frames =
                        ZLinkJavaRawMeshNodeTestAccess.instanceSpotFollowFrames(
                                new InstanceSpotFollow(
                                        caller.lifecycleGeneration(),
                                        caller.routingId(),
                                        "marker-spot",
                                        0,
                                        oldFence()),
                                targetMarkerFence,
                                List.of(packet, data));
                sendFrames(previous, targetMarkerFence, frames);
            }
        }

        void assertNoMoreDeliveries() throws Exception {
            // Ordering barrier on the previous -> target connection: any earlier forwarded
            // message must arrive at the target before this marker.
            sendMarker();
            var next = deliveries.poll(2, TimeUnit.SECONDS);
            assertNotNull(next, "marker did not reach target");
            assertEquals(
                    "marker",
                    next.payload(),
                    "unexpected earlier delivery arrived before marker: " + next);
        }

        void sendFrames(ZLinkJavaRawMeshNode sender, SpotRouteFence fence, List<byte[]> frames)
                throws Exception {
            ZLinkJavaRawMeshNodeTestAccess.sendFrames(sender, fence, frames)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
        }

        void assertDrop(ZLinkDispatchErrorReporter reportingOwner) throws Exception {
            await(() -> reportingOwner.reportedCount() > 0);
            assertNoMoreDeliveries();
            assertEquals(1, reportingOwner.reportedCount());
            assertEquals(
                    0,
                    (reportingOwner == oldDiagnostics ? targetDiagnostics : oldDiagnostics)
                            .reportedCount());
        }

        @Override
        public void close() {
            caller.close();
            previous.close();
            target.close();
            context.close();
        }
    }

    private static ZLinkDispatchErrorReporter reporter() {
        return new ZLinkDispatchErrorReporter(
                new ZLinkDispatchOptionsRegistration(),
                ZLinkHandlerActivator.reflection(),
                Runnable::run);
    }

    private static ZLinkJavaRawMeshNode node(Context context, String name) {
        var node = new ZLinkJavaRawMeshNode(context, "mesh");
        node.setRoutingId(RoutingId.from(name));
        node.setBind("inproc://instance-follow-" + name + "-" + System.nanoTime());
        return node;
    }

    private static InstanceRouteFence route(
            ZLinkJavaRawMeshNode node, long object, long authority, long lease) {
        return new InstanceRouteFence(
                node.routingId(),
                node.lifecycleGeneration(),
                "spot",
                object,
                "owner",
                authority,
                lease,
                "store");
    }

    private static SpotRouteFence fence(InstanceRouteFence route) {
        return new SpotRouteFence(
                route.targetSpotId(),
                route.objectGeneration(),
                route.targetNodeRid(),
                route.targetNodeGeneration(),
                route.authorityOwnerGeneration(),
                route.leaseGeneration());
    }

    private static boolean admitted(ZLinkJavaRawMeshNode from, ZLinkJavaRawMeshNode peer) {
        return from.peers().stream()
                .anyMatch(
                        value ->
                                value.routingId().equals(peer.routingId())
                                        && value.state() == MeshPeerState.ADMITTED);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("service routes did not become ready");
            }
            Thread.sleep(1);
        }
    }

    private record Delivery(
            RoutingId sender,
            long senderGeneration,
            String sourceSpot,
            boolean request,
            long operationHigh,
            long operationLow,
            Map<String, String> metadata,
            String payload) {}
}
