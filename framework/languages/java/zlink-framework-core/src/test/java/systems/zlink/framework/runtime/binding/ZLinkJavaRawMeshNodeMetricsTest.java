package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;

import com.google.protobuf.ByteString;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkJavaRawMeshNodeMetricsTest {
    @Test
    void instanceRequestDoesNotSubmitToUnadmittedCoreRoute() throws Exception {
        try (Context context = Zlink.createContext();
                var source = node(context, "unadmitted-source");
                RouterSocket target = context.createRouterSocket();
                Received inbound = new Received()) {
            RoutingId targetRid = RoutingId.from("unadmitted-target");
            String endpoint = "inproc://unadmitted-instance-" + java.util.UUID.randomUUID();
            target.setRoutingId(targetRid);
            target.options().probe(true);
            target.options().linger(Duration.ZERO);
            target.bind(endpoint);
            source.start();
            source.connectPeer(endpoint, targetRid);
            await(
                    () -> {
                        target.recv(inbound, RecvFlags.DONT_WAIT);
                        inbound.close();
                        return target.routesSnapshot().stream()
                                .anyMatch(route -> route.routingId().equals(source.routingId()));
                    });
            Duration timeout = Duration.ofMillis(250);
            var route =
                    new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                            targetRid,
                            1,
                            "unadmitted-room",
                            "mesh",
                            "room",
                            "1",
                            System.currentTimeMillis() + timeout.toMillis());
            var admission = new CompletableFuture<Void>();
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var request =
                        systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages.observe(
                                ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                        source,
                                        route,
                                        "room",
                                        null,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, body),
                                        timeout,
                                        admission),
                                admission);
                var replyFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> request.toCompletableFuture().get(2, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        ((ZLinkFrameworkException) replyFailure.getCause()).kind());
                var admissionFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        request.admitted()
                                                .toCompletableFuture()
                                                .get(2, TimeUnit.SECONDS));
                assertSame(replyFailure.getCause(), admissionFailure.getCause());
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void receivedOwnerFenceRefusalRetainsFrameworkOrigin(boolean ownerRefusal) throws Exception {
        try (Pair pair = new Pair();
                Message packet = Message.from("Packet");
                Message body = Message.from("body")) {
            var spots = (ZLinkJavaRawSpotNode) pair.target.spotNode();
            spots.setSpotAdmissionResolver(
                    (spot, generation, instance, activation, route) ->
                            CompletableFuture.completedFuture(
                                    ownerRefusal
                                            ? systems.zlink.framework.runtime.messaging
                                                    .ZLinkFrameworkErrorOrigin.ownerFenceRefusal(
                                                    "old owner")
                                            : new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "application unavailable")));
            var invalidations = new java.util.concurrent.atomic.AtomicInteger();
            var resolver =
                    new systems.zlink.framework.runtime.internal.spots
                            .SpotTransportAddressResolver() {
                        public CompletionStage<
                                        java.util.Optional<
                                                systems.zlink.framework.runtime.internal.spots
                                                        .SpotTransportAddress>>
                                resolve(String spot) {
                            return CompletableFuture.completedFuture(java.util.Optional.empty());
                        }

                        public void invalidate(String spot) {
                            invalidations.incrementAndGet();
                        }
                    };
            var submitted =
                    resolver.observeTerminal(
                            "stale",
                            ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                    pair.source,
                                    pair.instanceRoute("stale"),
                                    "missing",
                                    null,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(packet, body),
                                    Duration.ofSeconds(2),
                                    null));
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> submitted.toCompletableFuture().get(2, TimeUnit.SECONDS));
            var error = (ZLinkFrameworkException) failure.getCause();
            assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, error.kind());
            assertEquals(
                    ownerRefusal,
                    systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin.isFramework(
                            error));
            assertEquals(ownerRefusal ? 1 : 0, invalidations.get());
            assertEquals(
                    ownerRefusal
                            ? FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE
                            : FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                    systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping
                            .causeCode(error));
        }
    }

    @Test
    void notMaterializedInstanceFailuresReportOncePerMessage() throws Exception {
        try (DispatchDiagnostics diagnostics = new DispatchDiagnostics();
                Pair pair = new Pair()) {
            var reporter =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            pair.target.setDispatchErrorReporter(reporter);
            long count = 0;
            for (boolean local : List.of(false, true)) {
                for (boolean request : List.of(true, false)) {
                    var route = pair.instanceRoute("absent-" + local + "-" + request);
                    var caller = local ? pair.target : pair.source;
                    try (Message packet = Message.from("Packet");
                            Message body = Message.from("body")) {
                        CompletionStage<?> submitted =
                                request
                                        ? ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                                caller,
                                                route,
                                                "absent",
                                                null,
                                                MetadataFrame.getDefaultInstance(),
                                                List.of(packet, body),
                                                Duration.ofSeconds(2),
                                                null)
                                        : caller.submitInstanceSpotSend(
                                                route,
                                                "absent",
                                                null,
                                                MetadataFrame.getDefaultInstance(),
                                                List.of(packet, body));
                        if (request || local) {
                            var failure =
                                    assertThrows(
                                            java.util.concurrent.ExecutionException.class,
                                            () ->
                                                    submitted
                                                            .toCompletableFuture()
                                                            .get(2, TimeUnit.SECONDS));
                            assertEquals(
                                    ZLinkFrameworkErrorKind.NOT_FOUND,
                                    ((ZLinkFrameworkException) failure.getCause()).kind());
                        } else {
                            submitted.toCompletableFuture().get(2, TimeUnit.SECONDS);
                        }
                        diagnostics.expect(
                                request ? "request" : "send",
                                request ? (local ? "fail_caller" : "reply_error") : "drop",
                                "no_handler");
                        assertEquals(++count, reporter.reportedCount());
                    }
                }
            }
            assertEquals(4, reporter.reportedCount());
            assertTrue(diagnostics.events.isEmpty());
        }
    }

    @Test
    void instanceActivationRecoveryRequestFailureReportsOnceWithoutReply() throws Exception {
        try (DispatchDiagnostics diagnostics = new DispatchDiagnostics();
                Pair pair = new Pair()) {
            var reporter =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            pair.target.setDispatchErrorReporter(reporter);
            pair.target.registerInstanceSpotType(
                    "missing",
                    (ignored, route, spot) ->
                            CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.NOT_FOUND,
                                            "recovered activation handler is missing")));
            var route = pair.instanceRoute("recovered-request-missing");
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var payload =
                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(packet, body));
                var envelope =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope(
                                route.targetSpotId(),
                                "missing",
                                "mesh",
                                pair.target.routingId(),
                                pair.target.lifecycleGeneration(),
                                Long.toString(pair.target.status().descriptorRevision()),
                                pair.source.routingId(),
                                pair.source.lifecycleGeneration(),
                                java.util.Optional.empty(),
                                true,
                                1,
                                1,
                                1L,
                                System.currentTimeMillis() + 2000,
                                ServiceWireV1.MetadataFrame.getDefaultInstance(),
                                payload.descriptor(),
                                ByteString.copyFrom(payload.payloadForCodec()));
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () ->
                                pair.target
                                        .recoverInstanceActivation(envelope, route)
                                        .toCompletableFuture()
                                        .get(2, TimeUnit.SECONDS));
                assertEquals(1, reporter.reportedCount());
                diagnostics.expect("request", "fail_caller", "no_handler");
                assertTrue(diagnostics.events.isEmpty());
            }
        }
    }

    @Test
    void disconnectedInstanceRequestsKeepTheirAdmissionDeadline() throws Exception {
        try (Pair pair = new Pair()) {
            var route =
                    new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                            pair.target.routingId(),
                            pair.target.lifecycleGeneration(),
                            "cold-disconnect",
                            "mesh",
                            "unmaterialized",
                            Long.toString(pair.target.status().descriptorRevision()),
                            System.currentTimeMillis() + 5000);
            pair.source.removePeerConnection(pair.source.connectionIntentIds().getFirst());
            await(() -> !pair.source.isPeerTransportConnected(pair.target.routingId()));
            assertTrue(pair.source.connectionIntentIds().isEmpty());
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var readyFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                                        pair.source,
                                                        pair.instanceRoute("ready-disconnect"),
                                                        "unmaterialized",
                                                        null,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(packet, body),
                                                        Duration.ofMillis(250),
                                                        null)
                                                .toCompletableFuture()
                                                .get(2, TimeUnit.SECONDS));
                var coldFailure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                                        pair.source,
                                                        route,
                                                        "unmaterialized",
                                                        null,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(packet, body),
                                                        Duration.ofMillis(250),
                                                        null)
                                                .toCompletableFuture()
                                                .get(2, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        ((ZLinkFrameworkException) readyFailure.getCause()).kind());
                assertEquals(
                        ((ZLinkFrameworkException) readyFailure.getCause()).kind(),
                        ((ZLinkFrameworkException) coldFailure.getCause()).kind());
            }
        }
    }

    @Test
    void requestAfterAConnectionRemovalKeepsItsOwnDeadline() throws Exception {
        try (Pair pair = new Pair();
                Message packet = Message.from("Packet");
                Message body = Message.from("body")) {
            var intent = pair.source.connectionIntentIds().getFirst();
            var late =
                    requestBeforeRemovalIsReported(
                            pair,
                            () -> pair.source.removePeerConnection(intent),
                            () -> pair.request("after-removal", packet, body, 1000));
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> late.get(5, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    ((ZLinkFrameworkException) failure.getCause()).kind());
        }
    }

    @Test
    void requestAfterAReconnectionIsAnswered() throws Exception {
        try (Pair pair = new Pair();
                Message packet = Message.from("Packet");
                Message body = Message.from("body")) {
            var handled = new java.util.concurrent.atomic.AtomicInteger();
            registerReplyingSpot(pair, handled);
            ((ZLinkJavaRawSpotNode) pair.target.spotNode())
                    .registerInstanceSpotAuthority("reply", pair.instanceRoute("reconnected"));
            var intent = pair.source.connectionIntentIds().getFirst();
            var answered =
                    requestBeforeRemovalIsReported(
                            pair,
                            () -> {
                                pair.source.removePeerConnection(intent);
                                // Core can lose a connection made before the removed one ended.
                                await(
                                        () ->
                                                !pair.target.isPeerTransportConnected(
                                                        pair.source.routingId()));
                                pair.source.connectPeer(
                                        pair.target.status().localEndpoint(),
                                        pair.target.routingId());
                            },
                            () -> pair.request("reconnected", packet, body, 5000));
            Message.closeAll(answered.get(10, TimeUnit.SECONDS));
            assertEquals(1, handled.get());
        }
    }

    @Test
    void recoveredInstanceRequestRetainsRequestClassificationWithoutSendingReply()
            throws Exception {
        try (Pair pair = new Pair()) {
            long replyRouteId = 43;
            var route = pair.instanceRoute("recovered-reply");
            var handled = new java.util.concurrent.atomic.AtomicInteger();
            registerReplyingSpot(pair, handled);
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var payload =
                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(packet, body));
                var envelope =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkInstanceActivationRecoveryCodec.RecoveryEnvelope(
                                route.targetSpotId(),
                                "reply",
                                "mesh",
                                pair.target.routingId(),
                                pair.target.lifecycleGeneration(),
                                Long.toString(pair.target.status().descriptorRevision()),
                                pair.source.routingId(),
                                pair.source.lifecycleGeneration(),
                                java.util.Optional.empty(),
                                true,
                                0,
                                replyRouteId,
                                replyRouteId,
                                System.currentTimeMillis() + 5000,
                                ServiceWireV1.MetadataFrame.getDefaultInstance(),
                                payload.descriptor(),
                                ByteString.copyFrom(payload.payloadForCodec()));
                pair.target
                        .recoverInstanceActivation(envelope, route)
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                assertEquals(1, handled.get());
            }
        }
    }

    @Test
    void instanceActivationRequestFailureReportsOnce() throws Exception {
        try (DispatchDiagnostics diagnostics = new DispatchDiagnostics();
                Pair pair = new Pair()) {
            var reporter =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            pair.target.setDispatchErrorReporter(reporter);
            var spots = (ZLinkJavaRawSpotNode) pair.target.spotNode();
            spots.registerInstanceSpotType(
                    "missing",
                    (ignored, route, spot) ->
                            CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.NOT_FOUND,
                                            "activation handler is missing")));
            var route = pair.instanceRoute("request-missing");
            spots.registerInstanceSpotAuthority("missing", route);
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var failure =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () ->
                                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                                        pair.source,
                                                        route,
                                                        "missing",
                                                        null,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(packet, body),
                                                        Duration.ofSeconds(2),
                                                        null)
                                                .toCompletableFuture()
                                                .get(2, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.NOT_FOUND,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
                assertEquals(1, reporter.reportedCount());
                diagnostics.expect("request", "reply_error", "no_handler");
                assertTrue(diagnostics.events.isEmpty());
            }
        }
    }

    @Test
    void instanceActivationUsesCanonicalDispatchReasonsOnce() throws Exception {
        try (DispatchDiagnostics diagnostics = new DispatchDiagnostics();
                Pair pair = new Pair()) {
            var reporter =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            pair.target.setDispatchErrorReporter(reporter);
            var spots = (ZLinkJavaRawSpotNode) pair.target.spotNode();
            long diagnosticCount = 0;
            for (var expected :
                    List.of(
                            Map.entry(ZLinkFrameworkErrorKind.NOT_FOUND, "no_handler"),
                            Map.entry(ZLinkFrameworkErrorKind.TYPE_MISMATCH, "handler_exception"),
                            Map.entry(ZLinkFrameworkErrorKind.UNAVAILABLE, "stale_target"),
                            Map.entry(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, "invalid_frame"),
                            Map.entry(ZLinkFrameworkErrorKind.SHUTTING_DOWN, "shutdown"))) {
                var kind = expected.getKey();
                String type = kind.name();
                spots.registerInstanceSpotType(
                        type,
                        (ignored, route, spot) ->
                                CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(kind, "activation failed")));
                var route = pair.instanceRoute(type);
                spots.registerInstanceSpotAuthority(type, route);
                try (Message packet = Message.from("Packet");
                        Message body = Message.from("body")) {
                    pair.source
                            .sendInstanceSpot(
                                    route,
                                    type,
                                    null,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(packet, body))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                }
                diagnostics.expect("send", "drop", expected.getValue());
                assertEquals(++diagnosticCount, reporter.reportedCount());
            }
            assertEquals(5, reporter.reportedCount());
            assertTrue(diagnostics.events.isEmpty());
        }
    }

    @Test
    void malformedOneWayWireRecordsDecodeDropsAtDefaultLogging() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                Pair pair = new Pair()) {
            byte[] invalidPayload = {0};
            pair.send(
                    ZLinkRouteMeshApplicationWire.bytes(
                            ZLinkRouteMeshApplicationWire.node(
                                    null, MetadataFrame.getDefaultInstance()),
                            invalidPayload));
            sink.expectDrop("node", "decode_error");
            pair.send(
                    ZLinkRouteMeshApplicationWire.bytes(
                            ZLinkRouteMeshApplicationWire.channel(
                                    com.google.protobuf.ByteString.copyFromUtf8("orders"), null),
                            invalidPayload));
            sink.expectDrop("channel", "decode_error");
            var fence =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "spot",
                            1,
                            pair.target.routingId(),
                            pair.target.lifecycleGeneration(),
                            1,
                            1);
            pair.send(
                    ZLinkRouteMeshApplicationWire.bytes(
                            ZLinkRouteMeshApplicationWire.spot(
                                    new ZLinkServiceM6BWireCodec.SpotMessage(
                                            false, null, 1, 1, 0, "source-spot", fence)),
                            invalidPayload));
            sink.expectDrop("spot", "decode_error");
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void malformedRequestAndLogicalMulticastDoNotCountAsOneWayDrops() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                Pair pair = new Pair()) {
            // The request's terminal reply is a deterministic receive barrier.
            List<byte[]> reply =
                    pair.port()
                            .request(
                                    pair.router(),
                                    pair.target.routingId(),
                                    ZLinkRouteMeshApplicationWire.bytes(
                                            ZLinkRouteMeshApplicationWire.node(
                                                    41L, MetadataFrame.getDefaultInstance()),
                                            new byte[] {0}),
                                    Duration.ofSeconds(2),
                                    null)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
            assertEquals(
                    104,
                    ZLinkServiceM6AWireCodec.replyStatus(
                                    ZLinkServiceM6AWireCodec.readReply(
                                            java.nio.ByteBuffer.wrap(reply.getFirst()),
                                            zlink.framework.service.v1.ServiceWireV1
                                                    .MeshOperationKind
                                                    .MESH_OPERATION_KIND_NODE_REQUEST_VALUE,
                                            41))
                            .terminalResult());
            pair.send(
                    ZLinkRouteMeshApplicationWire.bytes(
                            ZLinkRouteMeshApplicationWire.multicast(
                                    "orders",
                                    "topic",
                                    "source-spot",
                                    MetadataFrame.getDefaultInstance()),
                            new byte[] {0}));
            pair.port()
                    .request(
                            pair.router(),
                            pair.target.routingId(),
                            ZLinkRouteMeshApplicationWire.bytes(
                                    ZLinkRouteMeshApplicationWire.node(
                                            42L, MetadataFrame.getDefaultInstance()),
                                    new byte[] {0}),
                            Duration.ofSeconds(2),
                            null)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void instanceActivationFailuresPreserveUnavailableAndMissingHandlerReasons() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                Pair pair = new Pair()) {
            var spots = (ZLinkJavaRawSpotNode) pair.target.spotNode();
            spots.registerInstanceSpotType(
                    "full",
                    (type, route, spot) ->
                            CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                                            "activation unavailable")));
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var route = pair.instanceRoute("missing");
                spots.registerInstanceSpotAuthority("unregistered", route);
                pair.source
                        .sendInstanceSpot(
                                route,
                                "unregistered",
                                null,
                                MetadataFrame.getDefaultInstance(),
                                List.of(packet, body))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                sink.expectDrop("instance_spot", "no_handler");
            }
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                var route = pair.instanceRoute("full");
                spots.registerInstanceSpotAuthority("full", route);
                pair.source
                        .sendInstanceSpot(
                                route,
                                "full",
                                null,
                                MetadataFrame.getDefaultInstance(),
                                List.of(packet, body))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                sink.expectDrop("instance_spot", "no_handler");
                sink.expectActivation("full", "rejected");
            }
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void instanceActivationRejectionIsNotAssumedToBeBackpressure() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                Pair pair = new Pair()) {
            var spots = (ZLinkJavaRawSpotNode) pair.target.spotNode();
            for (var kind :
                    List.of(
                            ZLinkFrameworkErrorKind.REJECTED,
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                            ZLinkFrameworkErrorKind.UNAVAILABLE,
                            ZLinkFrameworkErrorKind.INTERNAL_FAILURE)) {
                String type = kind.name();
                spots.registerInstanceSpotType(
                        type,
                        (ignored, route, spot) ->
                                CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(kind, "activation failed")));
                try (Message packet = Message.from("Packet");
                        Message body = Message.from("body")) {
                    var route = pair.instanceRoute(type);
                    spots.registerInstanceSpotAuthority(type, route);
                    pair.source
                            .sendInstanceSpot(
                                    route,
                                    type,
                                    null,
                                    MetadataFrame.getDefaultInstance(),
                                    List.of(packet, body))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                }
                sink.expectDrop(
                        "instance_spot",
                        switch (kind) {
                            case SHUTTING_DOWN -> "shutdown";
                            case PROTOCOL_ERROR -> "decode_error";
                            case NOT_FOUND, TYPE_MISMATCH -> "stale_target";
                            default -> "no_handler";
                        });
                sink.expectActivation(
                        type,
                        switch (kind) {
                            case SHUTTING_DOWN -> "shutdown";
                            case TYPE_MISMATCH -> "conflict";
                            default -> "rejected";
                        });
            }
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void generatedNodeSendDispatchesRawApplicationPayload() throws Exception {
        var delivered = new CompletableFuture<java.util.List<byte[]>>();
        var head =
                zlink.framework.service.v1.ServiceWireV1.ServiceRecord.newBuilder()
                        .setNodeSend(
                                zlink.framework.service.v1.ServiceWireV1.NodeSend.newBuilder()
                                        .setPayloadDescriptor(
                                                zlink.framework.service.v1.ServiceWireV1
                                                        .PayloadDescriptor.newBuilder()
                                                        .setPacketName("Packet")
                                                        .setContentType("application/json")))
                        .build();
        byte[] payload = "{}".getBytes(java.nio.charset.StandardCharsets.UTF_8);
        org.junit.jupiter.api.Assertions.assertNull(
                ZLinkServiceM6AWireCodec.recordViolation(
                        head,
                        payload.length,
                        systems.zlink.framework.runtime.internal.service.ServiceWireValidator
                                .NO_CONTEXT));
        try (Pair pair = new Pair()) {
            pair.target.setApplicationReceiver(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkMeshApplicationReceiver() {
                        @Override
                        public void accept(
                                systems.zlink.framework.runtime.internal.backend
                                                .ZLinkMeshDispatchRecord
                                        record) {
                            try (record) {
                                delivered.complete(
                                        record.parts().stream().map(Message::toByteArray).toList());
                            }
                        }

                        @Override
                        public CompletableFuture<Integer> submitLocalNodeSend(
                                RoutingId source, MetadataFrame metadata, List<Message> parts) {
                            throw new AssertionError("Expected remote Node dispatch");
                        }
                    });
            pair.send(
                    List.of(
                            ZLinkServiceM6AWireCodec.encodeRecord(
                                    head, java.nio.ByteBuffer.wrap(payload))));
            var parts = delivered.get(2, TimeUnit.SECONDS);
            org.junit.jupiter.api.Assertions.assertArrayEquals(
                    "Packet".getBytes(java.nio.charset.StandardCharsets.UTF_8), parts.get(0));
            org.junit.jupiter.api.Assertions.assertArrayEquals(payload, parts.get(1));
        }
    }

    @Test
    void instanceAdmissionFenceFailureCountsStaleTargetOnce() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                Pair pair = new Pair()) {
            var stale =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            pair.instanceRoute("stale"),
                            true,
                            pair.source.lifecycleGeneration() + 1,
                            pair.source.routingId(),
                            null,
                            false,
                            0,
                            0,
                            null);
            try (Message packet = Message.from("Packet");
                    Message body = Message.from("body")) {
                pair.send(
                        ZLinkRouteMeshApplicationWire.bytes(
                                ZLinkRouteMeshApplicationWire.instance(
                                        stale, MetadataFrame.getDefaultInstance()),
                                List.of(packet, body)));
            }
            sink.expectDrop("instance_spot", "stale_target");
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void failedSendAndRequestSelectionsUseOnlySpecifiedReasons() throws Exception {
        RecordingSink sink = new RecordingSink();
        try (var metrics = ZLinkRuntimeMetrics.install(sink);
                var context = Zlink.createContext();
                var node = node(context, "selection")) {
            node.start();
            var topology = node.topology;
            RoutingId peer = RoutingId.from("selection-peer");
            for (String reason : List.of("no_member", "not_ready", "draining")) {
                if (!reason.equals("no_member")) {
                    boolean preparing = reason.equals("not_ready");
                    var current = topology.localDescriptor();
                    var descriptor =
                            new ZLinkServiceNodeDescriptor(
                                    "mesh",
                                    peer,
                                    1,
                                    preparing ? 1 : 2,
                                    "inproc://selection-peer",
                                    List.of(new ZLinkServiceNodeDescriptor.Channel("orders", 100)),
                                    preparing
                                            ? ZLinkServiceNodeDescriptor.State.PREPARING
                                            : ZLinkServiceNodeDescriptor.State.DRAINING,
                                    current.securityIdentity(),
                                    current.applicationVersion(),
                                    current.protocolCapabilities(),
                                    ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                                    100,
                                    1,
                                    0,
                                    0,
                                    0);
                    assertEquals(
                            ZLinkServiceTopologyRegistry.AdmissionResult.ADMITTED,
                            topology.admit(
                                    descriptor,
                                    "connection",
                                    preparing
                                            ? ServiceRecord.HELLO_FIELD_NUMBER
                                            : ServiceRecord.UPDATE_FIELD_NUMBER));
                }
                try (Message packet = Message.from("Packet");
                        Message body = Message.from("body")) {
                    assertThrows(
                            Exception.class,
                            () ->
                                    node.sendChannel(
                                                    "orders",
                                                    MetadataFrame.getDefaultInstance(),
                                                    List.of(packet, body))
                                            .toCompletableFuture()
                                            .get());
                    sink.expectSelection(reason);
                }
                try (Message packet = Message.from("Packet");
                        Message body = Message.from("body")) {
                    assertThrows(
                            Exception.class,
                            () ->
                                    node.requestChannel(
                                                    "orders",
                                                    MetadataFrame.getDefaultInstance(),
                                                    List.of(packet, body),
                                                    Duration.ofSeconds(2),
                                                    null,
                                                    null,
                                                    null)
                                            .toCompletableFuture()
                                            .get());
                    sink.expectSelection(reason);
                }
            }
            assertTrue(sink.events.isEmpty());
        }
    }

    @Test
    void configuredAndConnectedReadExistingDescriptorAndTransportState() throws Exception {
        try (Pair pair = new Pair()) {
            assertEquals(List.of(pair.target.routingId()), pair.source.configuredPeerIds());
            assertTrue(pair.source.isPeerTransportConnected(pair.target.routingId()));
            RoutingId discovered = RoutingId.from("discovered-before-connect");
            pair.source
                    .observePeerAdmissionExpectation(
                            discovered,
                            "inproc://discovered",
                            17,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .join();
            assertTrue(pair.source.configuredPeerIds().contains(discovered));
            assertFalse(pair.source.isPeerTransportConnected(discovered));
            pair.source.forgetPeerAdmissionExpectation(discovered).toCompletableFuture().join();
            assertFalse(pair.source.configuredPeerIds().contains(discovered));
            pair.target.close();
            await(() -> !pair.source.isPeerTransportConnected(pair.target.routingId()));
        }
    }

    @Test
    void readyTopologyMetricsFollowServiceReadinessAndDrainingLifecycle() throws Exception {
        RoutingId targetRid = RoutingId.from("metrics-ready-target");
        String endpoint = "inproc://metrics-ready-" + java.util.UUID.randomUUID();
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setObjectRole(ZLinkMeshNodeObjectRole.SERVER);
            target.addChannel("orders");
            target.setChannelWeight("orders", 100);
            target.deferServiceReadyPublication();
            source.setRoutingId(RoutingId.from("metrics-ready-source"));
            source.setBind("inproc://metrics-ready-source-" + java.util.UUID.randomUUID());

            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);
            await(
                    () ->
                            source.peers().stream()
                                    .anyMatch(peer -> peer.state() == MeshPeerState.ADMITTED));

            assertTrue(source.isPeerTransportConnected(targetRid));
            assertEquals(0, source.readyPeerCount());
            assertEquals(0, source.readyChannelMemberCount("orders"));

            target.markServiceReady();
            await(
                    () ->
                            source.readyPeerCount() == 1
                                    && source.readyChannelMemberCount("orders") == 1);

            target.markServiceDraining();
            await(
                    () ->
                            source.readyPeerCount() == 0
                                    && source.readyChannelMemberCount("orders") == 0);
        }
    }

    private static ZLinkJavaRawMeshNode node(Context context, String name) {
        var node = new ZLinkJavaRawMeshNode(context, "mesh");
        node.setRoutingId(RoutingId.from(name));
        node.setBind("inproc://metrics-" + name + "-" + java.util.UUID.randomUUID());
        return node;
    }

    private static void registerReplyingSpot(
            Pair pair, java.util.concurrent.atomic.AtomicInteger handled) {
        ((ZLinkJavaRawSpotNode) pair.target.spotNode())
                .registerInstanceSpotType(
                        "reply",
                        (type, ignored, spot) -> {
                            spot.onDispatchEvent(
                                    new systems.zlink.framework.runtime.internal.backend
                                            .ZLinkInternalAsyncSpotDispatchHandler() {
                                        @Override
                                        public CompletionStage<Void> handleAsync(
                                                systems.zlink.framework.runtime.internal.backend
                                                                .ZLinkBackendSpotDispatchInfo
                                                        info) {
                                            return CompletableFuture.completedFuture(null);
                                        }

                                        @Override
                                        public CompletionStage<Void> handleRoute(
                                                systems.zlink.framework.runtime.internal.backend
                                                                .ZLinkBackendReceived
                                                        received,
                                                java.util.concurrent.CompletableFuture<Void>
                                                        requestAdmission) {
                                            assertTrue(received.isRequest());
                                            if (requestAdmission != null)
                                                requestAdmission.complete(null);
                                            handled.incrementAndGet();
                                            try (Message reply = Message.from("recovered")) {
                                                received.reply().accept(List.of(reply));
                                            }
                                            return CompletableFuture.completedFuture(null);
                                        }
                                    });
                            return CompletableFuture.completedFuture(null);
                        });
    }

    /**
     * Removes the connection and starts a request before the removal reports the end of the peer.
     * One descriptor turn queues the retirement turn and then the request on the transport lane,
     * and stays until the request waits, so the turn that reports the end follows it. The observer
     * that waited at the removal is notified last: its notice proves that a notice for the request,
     * if there was one, already entered the transport lane.
     */
    private static CompletableFuture<List<Message>> requestBeforeRemovalIsReported(
            Pair pair, Runnable removal, Supplier<CompletionStage<List<Message>>> request)
            throws Exception {
        var transport = pair.port().stateLane();
        var observers = pair.source.stateListeners;
        var started = new CompletableFuture<CompletionStage<List<Message>>>();
        var reported = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        try (var waiting =
                pair.source.onPeerStateChanged(
                        pair.target.routingId(), () -> {}, () -> reported.complete(null))) {
            int registered = observers.size();
            pair.source
                    .descriptorStateLaneForTest()
                    .submitTurn(
                            () -> {
                                // The node also enters the transport lane from a descriptor turn.
                                var releaseTransport = holdLane(transport);
                                try {
                                    removal.run();
                                    transport
                                            .runNowOrQueue(request::get)
                                            .thenAccept(started::complete);
                                } finally {
                                    releaseTransport.complete(null);
                                }
                                return release;
                            },
                            false)
                    .exceptionally(
                            failure -> {
                                started.completeExceptionally(failure);
                                return null;
                            });
            var result = started.get(5, TimeUnit.SECONDS).toCompletableFuture();
            assertFalse(result.isDone(), "the request must wait for the peer");
            assertEquals(registered + 1, observers.size());
            java.util.Collections.swap(observers, registered - 1, registered);
            release.complete(null);
            reported.get(5, TimeUnit.SECONDS);
            return result;
        } finally {
            release.complete(null);
        }
    }

    private static CompletableFuture<Void> holdLane(
            systems.zlink.framework.runtime.internal.execution.ZLinkStateLane lane) {
        var held = new CompletableFuture<Void>();
        var release = new CompletableFuture<Void>();
        assertTrue(
                lane.tryPost(
                        () -> {
                            held.complete(null);
                            return release;
                        }));
        held.orTimeout(5, TimeUnit.SECONDS).join();
        return release;
    }

    private static void await(BooleanSupplier condition) {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() - deadline >= 0) {
                throw new AssertionError("runtime state transition was not observed");
            }
            Thread.yield();
        }
    }

    private static final class DispatchDiagnostics extends Handler implements AutoCloseable {
        private final Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        private final LinkedBlockingQueue<String> events = new LinkedBlockingQueue<>();

        private DispatchDiagnostics() {
            logger.addHandler(this);
        }

        @Override
        public void publish(LogRecord record) {
            if (record.getMessage().contains("event_id=zlink.dispatch_error")) {
                events.add(record.getMessage());
            }
        }

        private void expect(String kind, String action, String reason) throws Exception {
            String diagnostic = events.poll(2, TimeUnit.SECONDS);
            assertNotNull(diagnostic);
            assertTrue(diagnostic.contains("surface=instance_spot"), diagnostic);
            assertTrue(diagnostic.contains("kind=" + kind), diagnostic);
            assertTrue(diagnostic.contains("action=" + action), diagnostic);
            assertTrue(diagnostic.contains("reason=" + reason), diagnostic);
        }

        @Override
        public void flush() {}

        @Override
        public void close() {
            logger.removeHandler(this);
        }
    }

    private static final class Pair implements AutoCloseable {
        private final Context context = Zlink.createContext();
        private final ZLinkJavaRawMeshNode source = node(context, "source");
        private final ZLinkJavaRawMeshNode target = node(context, "target");

        Pair() {
            target.start();
            source.start();
            source.connectPeer(target.status().localEndpoint(), target.routingId());
            await(
                    () ->
                            source.peers().stream()
                                            .anyMatch(
                                                    peer -> peer.state() == MeshPeerState.ADMITTED)
                                    && target.peers().stream()
                                            .anyMatch(
                                                    peer ->
                                                            peer.state()
                                                                    == MeshPeerState.ADMITTED));
        }

        ZLinkJavaRawServicePort port() throws Exception {
            return source.port;
        }

        RouterSocket router() throws Exception {
            return source.router;
        }

        void send(List<byte[]> frames) throws Exception {
            port().send(router(), target.routingId(), frames)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
        }

        ZLinkServiceM6BWireCodec.InstanceRouteFence instanceRoute(String spotId) {
            return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                    target.routingId(),
                    target.lifecycleGeneration(),
                    spotId,
                    1,
                    "owner",
                    1,
                    1,
                    "store");
        }

        CompletionStage<List<Message>> request(
                String spotId, Message packet, Message body, long timeoutMs) {
            return ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                    source,
                    instanceRoute(spotId),
                    "reply",
                    null,
                    MetadataFrame.getDefaultInstance(),
                    List.of(packet, body),
                    Duration.ofMillis(timeoutMs),
                    null);
        }

        @Override
        public void close() {
            source.close();
            target.close();
            context.close();
        }
    }

    private record Event(String name, Map<String, String> tags) {}

    private static final class RecordingSink implements ZLinkRuntimeMetrics.Sink {
        final LinkedBlockingQueue<Event> events = new LinkedBlockingQueue<>();
        final LinkedBlockingQueue<Event> activations = new LinkedBlockingQueue<>();

        void expectActivation(String type, String outcome) throws Exception {
            assertEquals(
                    new Event(
                            "zlink.instance_spot.activations",
                            Map.of(
                                    "mesh_name",
                                    "mesh",
                                    "instance_spot_type",
                                    type,
                                    "outcome",
                                    outcome)),
                    activations.poll(2, TimeUnit.SECONDS));
            assertTrue(activations.isEmpty());
        }

        @Override
        public void increment(String name, Map<String, String> tags) {
            (name.equals("zlink.instance_spot.activations") ? activations : events)
                    .add(new Event(name, tags));
        }

        void expectDrop(String surface, String reason) throws Exception {
            Event event = events.poll(2, TimeUnit.SECONDS);
            assertNotNull(event);
            assertEquals(
                    new Event(
                            "zlink.mesh_node.messages.dropped",
                            Map.of(
                                    "mesh_name",
                                    "mesh",
                                    "surface",
                                    surface,
                                    "message_kind",
                                    "send",
                                    "reason",
                                    reason)),
                    event);
        }

        void expectSelection(String reason) throws Exception {
            Event event = events.poll(2, TimeUnit.SECONDS);
            assertNotNull(event);
            assertEquals(
                    new Event(
                            "zlink.mesh_node.channel.selection_failures",
                            Map.of(
                                    "mesh_name",
                                    "mesh",
                                    "channel_name",
                                    "orders",
                                    "reason",
                                    reason)),
                    event);
        }
    }
}
