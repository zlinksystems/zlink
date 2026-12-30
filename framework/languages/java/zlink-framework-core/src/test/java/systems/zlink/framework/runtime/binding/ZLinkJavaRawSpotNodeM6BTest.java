package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.channels.ZLinkChannelContentTypeFrame;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkBoundSessionSequence;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkBindingSubmissions;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1.MetadataEntry;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkJavaRawSpotNodeM6BTest {
    private static final Duration MULTICAST_TIMEOUT = Duration.ofSeconds(5);

    private static ZLinkJavaRawSpotNode.ActorSessionBinding localSessionBinding(
            ZLinkBackendActorRef actor,
            RoutingId nodeRid,
            long lifecycle,
            ZLinkInternalMeshNode.PeerAuthorityFence owner,
            RoutingId sessionRid) {
        return new ZLinkJavaRawSpotNode.ActorSessionBinding(
                nodeRid,
                lifecycle,
                owner.ownerId(),
                owner.ownerLeaseGeneration(),
                sessionRid,
                actor,
                lifecycle,
                5,
                41,
                7,
                true);
    }

    @Test
    void sharedBindRegistrationContractVectors() throws Exception {
        var fixture =
                new com.fasterxml.jackson.databind.ObjectMapper()
                        .readTree(
                                ZLinkWireFiles.protocolFixture("bind-registration-v1.json")
                                        .toFile());
        for (var vector : fixture.get("cases")) {
            try (var context = Zlink.createContext();
                    var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
                node.setRoutingId(RoutingId.from("registration-actor-owner"));
                node.setBind("inproc://registration-vector-" + System.nanoTime());
                node.start();
                var target = (ZLinkJavaRawSpotNode) node.spotNode();
                ZLinkBackendActorRef actor;
                try (Message create = Message.from("create")) {
                    actor = target.createActor("registration-actor", create);
                }
                target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
                var route =
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                actor, node.lifecycleGeneration(), 41, 1);
                var initial = fixture.get("current");
                assertTrue(
                        acceptRemoteStreamBinding(
                                target,
                                RoutingId.from(initial.get("node").asText()),
                                initial.get("lifecycle").asLong(),
                                initial.get("ownerId").asText(),
                                initial.get("lease").asLong(),
                                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                        1,
                                        route,
                                        RoutingId.from(initial.get("session").asText()),
                                        true,
                                        initial.get("generation").asLong())));
                var before = target.boundSessionRoute(actor).orElseThrow();
                var terminal =
                        new java.util.concurrent.atomic.AtomicReference<
                                ZLinkServiceM6BWireCodec.BoundSessionBindReply>();
                boolean accepted =
                        target.applyRemoteStreamBinding(
                                        RoutingId.from(vector.get("node").asText()),
                                        vector.get("lifecycle").asLong(),
                                        vector.get("ownerId").asText(),
                                        vector.get("lease").asLong(),
                                        new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                                2,
                                                route,
                                                RoutingId.from(vector.get("session").asText()),
                                                true,
                                                vector.get("generation").asLong()),
                                        terminal::set)
                                .toCompletableFuture()
                                .join();
                assertEquals(
                        vector.get("success").asBoolean(), accepted, vector.get("name").asText());
                var reply = terminal.get();
                var codec = new ZLinkServiceM6BWireCodec();
                assertEquals(
                        reply,
                        codec.decodeBoundSessionBindReply(
                                codec.encodeBoundSessionBindReply(reply, true), true));
                if (accepted) {
                    assertEquals(vector.get("generation").asLong(), reply.bindingGeneration());
                    assertEquals(41, reply.authorityOwnerGeneration());
                    assertEquals(
                            reply.bindingGeneration(),
                            target.boundSessionRoute(actor).orElseThrow().bindingGeneration());
                } else {
                    assertEquals(before, target.boundSessionRoute(actor).orElseThrow());
                    assertEquals(105, reply.terminalResult());
                    assertEquals(
                            FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE, reply.failureCode());
                }
            }
        }
    }

    @Test
    void bindRegistrationTableUsesOnlyLifecycleAndBindingIdentity() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId owner = RoutingId.from("registration-actor-owner");
            RoutingId source = RoutingId.from("registration-session-owner");
            RoutingId session = RoutingId.from("registration-session");
            node.setRoutingId(owner);
            node.setBind("inproc://registration-" + System.nanoTime());
            node.start();
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("registration-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            var initial = new ZLinkServiceM6BWireCodec.BoundSessionBind(1, route, session, true, 9);
            assertTrue(acceptRemoteStreamBinding(target, source, 7, initial));
            assertFalse(
                    acceptRemoteStreamBinding(
                            target,
                            source,
                            7,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    2, route, session, true, 8)));
            assertFalse(
                    acceptRemoteStreamBinding(
                            target,
                            source,
                            7,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    3, route, RoutingId.from("conflict"), true, 9)));
            // Lease changes do not change the identity or make a new owner lifecycle.
            assertTrue(acceptRemoteStreamBinding(target, source, 7, "renewed-owner", 2, initial));
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            source,
                            8,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    4, route, session, true, 1)));
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            RoutingId.from("new-owner"),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    5, route, session, true, 1)));
        }
    }

    @Test
    void readyFrameWithoutIntentPassesFalseToClosingOwnerAdmission() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var spots = (ZLinkJavaRawSpotNode) node.spotNode();
            spots.setSpotAdmissionResolver(
                    (spotId, generation, instanceIntent, activationPresent, route) -> {
                        assertFalse(instanceIntent);
                        assertFalse(activationPresent);
                        return CompletableFuture.completedFuture(
                                new ZLinkFrameworkException(
                                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                                .NOT_FOUND,
                                        "Closing owner rejects a request without Instance intent"));
                    });
            var message =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                    RoutingId.from("owner"),
                                    1,
                                    "spot",
                                    2,
                                    "owner",
                                    3,
                                    4,
                                    "version"),
                            false,
                            5,
                            RoutingId.from("source"),
                            null,
                            true,
                            6,
                            7,
                            8L);
            var record =
                    ZLinkServiceM6AWireCodec.parseHead(
                            ByteBuffer.wrap(
                                    ZLinkRouteMeshApplicationWire.instance(
                                                    message, MetadataFrame.getDefaultInstance())
                                            .toByteArray()));
            ZLinkServiceM6AWireCodec.validatePayload(record, 0, ServiceWireValidator.NO_CONTEXT);
            CompletableFuture<Throwable> rejected = new CompletableFuture<>();
            assertTrue(
                    spots.enqueueRemoteInstanceSpot(
                            RoutingId.from("source"),
                            ZLinkRouteMeshApplicationWire.instance(record.getInstanceSpot()),
                            MetadataFrame.getDefaultInstance(),
                            List.of(),
                            null,
                            ignored -> {},
                            rejected::complete));
            var failure = rejected.get(5, TimeUnit.SECONDS);
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                    ((ZLinkFrameworkException) failure).kind());
        }
    }

    @Test
    void serviceDescriptorStaysPreparingUntilHostMarksReady() throws Exception {
        RoutingId targetRid = RoutingId.from("jvm-ready-target");
        RoutingId sourceRid = RoutingId.from("jvm-ready-source");
        String endpoint = "inproc://jvm-service-ready-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setObjectRole(ZLinkMeshNodeObjectRole.SERVER);
            target.deferServiceReadyPublication();
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-service-ready-source-" + System.nanoTime());

            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);
            assertTrue(source.selectPlacementTarget().isEmpty());

            target.markServiceReady();
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            Optional<RoutingId> placement = source.selectPlacementTarget();
            while (placement.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(1);
                placement = source.selectPlacementTarget();
            }
            assertEquals(targetRid, placement.orElseThrow());
        }
    }

    @Test
    void remoteUserSpotCreateAndCloseUseExactTerminalOperations() throws Exception {
        String endpoint = "inproc://jvm-m6b-user-spot-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-m6b-user-spot-source");
        RoutingId targetRid = RoutingId.from("jvm-m6b-user-spot-target");
        String spotId = "jvm-m6b-user-spot-room";
        AtomicLong targetClock = new AtomicLong(System.currentTimeMillis());
        try (var context = Zlink.createContext();
                var target = new ZLinkJavaRawMeshNode(context, "mesh", targetClock::get);
                var source = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-m6b-user-spot-source-" + System.nanoTime());
            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            AtomicInteger createCalls = new AtomicInteger();
            AtomicInteger closeCalls = new AtomicInteger();
            target.setUserSpotOperationHandler(
                    new ZLinkInternalMeshNode.UserSpotOperationHandler() {
                        @Override
                        public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
                                ZLinkInternalMeshNode.UserSpotCreateRequest request) {
                            createCalls.incrementAndGet();
                            assertEquals(sourceRid, request.sourceNodeRid());
                            assertEquals(spotId, request.intent().spotId());
                            if (targetClock.get() >= request.intent().deadlineUnixMs()) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                                "create deadline expired"));
                            }
                            return CompletableFuture.completedFuture(
                                    new ZLinkInternalMeshNode.UserSpotCreateResponse(
                                            ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED,
                                            spotId,
                                            17,
                                            List.of(
                                                    Message.from("reply-name"),
                                                    Message.from("created"))));
                        }

                        @Override
                        public CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> close(
                                ZLinkInternalMeshNode.UserSpotCloseRequest request) {
                            closeCalls.incrementAndGet();
                            assertEquals(17, request.intent().target().objectGeneration());
                            return CompletableFuture.completedFuture(
                                    new ZLinkInternalMeshNode.UserSpotCloseResponse(true));
                        }
                    });

            long deadline = targetClock.get() + 2_000;
            var intent =
                    new ZLinkInternalMeshNode.UserSpotCreateIntent(
                            spotId,
                            "room-v1",
                            targetRid,
                            target.lifecycleGeneration(),
                            new systems.zlink.framework.runtime.internal.service
                                    .ZLinkServiceM6AWireCodec.ApplicationPayload(
                                    "ZLinkFrameworkCreationRequest",
                                    "application/json",
                                    new byte[] {'{', '}'}),
                            deadline);
            var application = ZLinkJavaRawMeshNodeTestAccess.applicationOperation();
            var firstCreate =
                    source.requestUserSpotCreate(
                            targetRid, intent, Duration.ofSeconds(2), 71, 73, application);
            var created = firstCreate.toCompletableFuture().get(2, TimeUnit.SECONDS);
            // A finished Create is not cached by operation ID; the retry runs the handler again
            // against the stored outcome (§7, §7.1).
            var retriedCreate =
                    source.requestUserSpotCreate(
                            targetRid, intent, Duration.ofSeconds(2), 71, 73, application);
            var retried = retriedCreate.toCompletableFuture().get(2, TimeUnit.SECONDS);
            targetClock.set(deadline + 200);
            var retriedAfterDeadline =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    source.requestUserSpotCreate(
                                                    targetRid,
                                                    intent,
                                                    Duration.ofSeconds(2),
                                                    71,
                                                    73,
                                                    application)
                                            .toCompletableFuture()
                                            .get(2, TimeUnit.SECONDS));
            try {
                assertEquals(
                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED, created.result());
                assertEquals(spotId, created.spotId());
                assertEquals(17, created.objectGeneration());
                assertEquals("created", created.applicationReply().getLast().toUtf8String());
                assertEquals("created", retried.applicationReply().getLast().toUtf8String());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(
                                        ZLinkFrameworkException.class,
                                        retriedAfterDeadline.getCause())
                                .kind());
            } finally {
                created.applicationReply().forEach(Message::close);
                retried.applicationReply().forEach(Message::close);
            }

            var expiredCreate =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    source.requestUserSpotCreate(
                                                    targetRid,
                                                    intent,
                                                    Duration.ofSeconds(2),
                                                    72,
                                                    74,
                                                    application)
                                            .toCompletableFuture()
                                            .get(2, TimeUnit.SECONDS));

            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, expiredCreate.getCause())
                            .kind());

            long closeDeadline = targetClock.get() + 2_000;
            var closed =
                    source.requestUserSpotClose(
                                    targetRid,
                                    new ZLinkInternalMeshNode.UserSpotCloseIntent(
                                            new ZLinkServiceM6BWireCodec.UserSpotCloseFence(
                                                    spotId,
                                                    17,
                                                    targetRid,
                                                    target.lifecycleGeneration(),
                                                    19,
                                                    "store-2"),
                                            closeDeadline),
                                    Duration.ofSeconds(2),
                                    application)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
            assertTrue(closed.closed());
            assertEquals(4, createCalls.get());
            assertEquals(1, closeCalls.get());
        }
    }

    @Test
    void spotSendUsesCurrentReadySpotAcrossGenerationChange() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-source");
            RoutingId targetRid = RoutingId.from("jvm-m6b-target");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot(sourceRid.toString());
            ZLinkBackendSpot target = node.spotNode().createSpot(targetRid.toString());

            try (Message stale = Message.from("stale-address")) {
                source.sendToSpot(
                                nodeRid,
                                targetRid.toString(),
                                target.lifecycleGeneration() + 1,
                                0L,
                                List.of(stale))
                        .toCompletableFuture()
                        .join();
            }
            try (Message current = Message.from("current")) {
                source.sendToSpot(
                                nodeRid,
                                targetRid.toString(),
                                target.lifecycleGeneration(),
                                0L,
                                List.of(current))
                        .toCompletableFuture()
                        .join();
            }
            try (var received = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                assertNotNull(received);
                assertEquals("stale-address", received.parts().getFirst().toUtf8String());
            }
            try (var received = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                assertNotNull(received);
                assertEquals("current", received.parts().getFirst().toUtf8String());
            }
        }
    }

    @Test
    void localSpotSendCompletesBeforeTargetHandler() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-local-send-boundary");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot("source");
            ZLinkBackendSpot target = node.spotNode().createSpot("target");
            CompletableFuture<Void> handlerCompletion = new CompletableFuture<>();
            target.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendSpotDispatchInfo
                                        info) {
                            return handlerCompletion;
                        }
                    });

            try (Message payload = Message.from("one-way")) {
                CompletionStage<Void> send =
                        source.sendToSpot(
                                nodeRid,
                                target.spotId(),
                                target.lifecycleGeneration(),
                                0L,
                                List.of(payload));
                try {
                    assertTrue(send.toCompletableFuture().isDone());
                    send.toCompletableFuture().join();
                } finally {
                    handlerCompletion.complete(null);
                }
            }
            try (var received = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                assertNotNull(received);
            }
        }
    }

    @Test
    void localSpotRouteRetainsWireContentType() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-content-type-node");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot("source");
            ZLinkBackendSpot target = node.spotNode().createSpot("target");
            try (Message packet = Message.from("Payload");
                    Message payload = Message.from("value");
                    Message contentType =
                            ZLinkChannelContentTypeFrame.encode("application/example")) {
                source.sendToSpot(
                                nodeRid,
                                target.spotId(),
                                target.lifecycleGeneration(),
                                0L,
                                List.of(packet, payload, contentType))
                        .toCompletableFuture()
                        .join();
                try (var received = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                    assertNotNull(received);
                    assertEquals("application/example", received.contentType());
                }
            }
        }
    }

    @Test
    void localActorDispatchRetainsWireContentType() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-actor-content-type-node");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid);
            node.start();
            installLocalActorAuthority(node);
            CompletableFuture<String> receivedContentType = new CompletableFuture<>();
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            return;
                        }
                        try {
                            receivedContentType.complete(
                                    info.actorMessages().getFirst().contentType());
                        } finally {
                            info.actorMessages()
                                    .forEach(
                                            systems.zlink.framework.runtime.internal.backend
                                                            .ZLinkBackendActorReceived
                                                    ::close);
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("actor-content-type", create);
            }
            try (Message packet = Message.from("Payload");
                    Message payload = Message.from("value");
                    Message contentType =
                            ZLinkChannelContentTypeFrame.encode("application/example")) {
                assertTrue(
                        node.spotNode()
                                .sendToActor(
                                        actorRoute(node, actor),
                                        List.of(packet, payload, contentType),
                                        SendFlags.DONT_WAIT));
                assertEquals("application/example", receivedContentType.get(1, TimeUnit.SECONDS));
            }
        }
    }

    private static MeshPeerEntry awaitAdmitted(ZLinkJavaRawMeshNode node)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            Optional<MeshPeerEntry> matched =
                    node.peers().stream()
                            .filter(peer -> peer.state() == MeshPeerState.ADMITTED)
                            .findFirst();
            if (matched.isPresent()) {
                return matched.orElseThrow();
            }
            Thread.sleep(1);
        }
        throw new AssertionError("ADMITTED peer was not observed");
    }

    private static MeshPeerEntry awaitAdmitted(ZLinkJavaRawMeshNode node, RoutingId peerRoutingId)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            Optional<MeshPeerEntry> matched =
                    node.peers().stream()
                            .filter(
                                    peer ->
                                            peer.routingId().equals(peerRoutingId)
                                                    && peer.state() == MeshPeerState.ADMITTED)
                            .findFirst();
            if (matched.isPresent()) {
                return matched.orElseThrow();
            }
            Thread.sleep(1);
        }
        throw new AssertionError("ADMITTED peer was not observed: " + peerRoutingId);
    }

    private static RoutingId awaitPlacementTarget(ZLinkJavaRawMeshNode node)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        Optional<RoutingId> placement = node.selectPlacementTarget();
        while (placement.isEmpty() && System.nanoTime() < deadline) {
            Thread.sleep(1);
            placement = node.selectPlacementTarget();
        }
        return placement.orElseThrow();
    }

    @Test
    void remoteSpotAndActorRejectStaleAuthorityOwnerGeneration() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-owner-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-owner-source");
            String spotId = "jvm-m6b-owner-spot";
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid);
            node.start();
            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendSpot spot = spots.createSpot(spotId);
            spot.rememberSpotAuthority(nodeRid, spotId, spot.lifecycleGeneration(), 31, 1);
            var staleSpot =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            false,
                            null,
                            sourceRid.toString(),
                            new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                    spotId,
                                    spot.lifecycleGeneration(),
                                    nodeRid,
                                    node.lifecycleGeneration(),
                                    32,
                                    1));
            assertFalse(
                    spots.enqueueRemoteSpot(
                            sourceRid,
                            staleSpot,
                            MetadataFrame.getDefaultInstance(),
                            List.of(),
                            ignored -> {}));

            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = spots.createActor("owner-actor", create);
            }
            spots.rememberActorAuthority(actor, 41, 1, spots.localNodeGeneration());
            var staleActor =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    actor, node.lifecycleGeneration(), 42, 1));
            assertFalse(spots.enqueueRemoteActor(sourceRid, staleActor, List.of(), ignored -> {}));
        }
    }

    @Test
    void exactRelocationForwardKeepsRawActorRequestContextUntilTargetReplay() throws Exception {
        String endpoint = "inproc://jvm-relocation-forward-" + System.nanoTime();
        String sourceEndpoint = "inproc://jvm-relocation-source-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-relocation-source");
        RoutingId targetRid = RoutingId.from("jvm-relocation-target");
        RoutingId callerRid = RoutingId.from("jvm-relocation-caller");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh");
                var caller = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(sourceRid);
            source.setBind(sourceEndpoint);
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            caller.setRoutingId(callerRid);
            caller.setBind("inproc://jvm-relocation-caller-" + System.nanoTime());
            source.start();
            target.start();
            caller.start();
            acceptExactSource(target, sourceRid, source.lifecycleGeneration());
            acceptExactSource(source, callerRid, caller.lifecycleGeneration());
            source.connectPeer(endpoint, targetRid);
            caller.connectPeer(sourceEndpoint, sourceRid);
            awaitAdmitted(source, targetRid);
            awaitAdmitted(caller, sourceRid);

            var sourceRoute =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(sourceRid, "moving-actor", 7),
                            source.lifecycleGeneration(),
                            11,
                            3);
            var targetRoute =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(targetRid, "moving-actor", 7),
                            target.lifecycleGeneration(),
                            12,
                            5);
            installActorFollow(source.spotNode(), sourceRoute, targetRoute);
            var sourceSpotRoute =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moving-spot", 17, sourceRid, source.lifecycleGeneration(), 21, 3);
            var targetSpotRoute =
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "moving-spot", 17, targetRid, target.lifecycleGeneration(), 22, 5);
            source.spotNode()
                    .installRelocationSpotForward(
                            sourceSpotRoute, targetSpotRoute, Duration.ofMinutes(1));

            List<String> targetFifo = new CopyOnWriteArrayList<>();
            List<String> targetSpotFifo = new CopyOnWriteArrayList<>();
            AtomicReference<Throwable> targetFailure = new AtomicReference<>();
            AtomicReference<java.util.function.Consumer<List<Message>>> targetRequestReply =
                    new AtomicReference<>();
            CompletableFuture<Void> receivedAll = new CompletableFuture<>();
            CompletableFuture<Void> receivedSpots = new CompletableFuture<>();
            target.spotNode()
                    .setRelocationStagingIngressHandler(
                            new ZLinkInternalSpotNode.RelocationStagingIngressHandler() {
                                @Override
                                public boolean handleSpot(
                                        ZLinkInternalMeshNode.PeerAuthorityFence peer,
                                        ZLinkServiceM6BWireCodec.SpotMessage header,
                                        MetadataFrame metadata,
                                        java.util.function.Supplier<WireRecord> acceptedRecord,
                                        int acceptedRecordSizeHint,
                                        List<Message> parts,
                                        String contentType,
                                        java.util.function.Consumer<List<Message>> reply,
                                        java.util.function.Consumer<Throwable> failure) {
                                    try {
                                        assertEquals(sourceRid, peer.sourceNodeRid());
                                        assertEquals(targetSpotRoute, header.target());
                                        assertTrue(acceptedRecord.get().size() > 0);
                                        targetSpotFifo.add(parts.getLast().toUtf8String());
                                        if (targetSpotFifo.size() == 2) {
                                            receivedSpots.complete(null);
                                        }
                                    } catch (Throwable error) {
                                        targetFailure.compareAndSet(null, error);
                                        receivedSpots.completeExceptionally(error);
                                    } finally {
                                        parts.forEach(Message::close);
                                    }
                                    return true;
                                }

                                @Override
                                public boolean handleActor(
                                        ZLinkInternalMeshNode.PeerAuthorityFence peer,
                                        ZLinkServiceM6BWireCodec.ActorMessage header,
                                        java.util.function.Supplier<WireRecord> acceptedRecord,
                                        List<Message> parts,
                                        String contentType,
                                        java.util.function.Consumer<List<Message>> reply,
                                        java.util.function.Consumer<Throwable> failure) {
                                    try {
                                        assertEquals(sourceRid, peer.sourceNodeRid());
                                        assertEquals(
                                                source.lifecycleGeneration(),
                                                peer.sourceNodeGeneration());
                                        assertEquals(targetRoute, header.target());
                                        assertTrue(acceptedRecord.get().size() > 0);
                                        targetFifo.add(parts.getLast().toUtf8String());
                                        if (header.request()) {
                                            assertTrue(
                                                    targetRequestReply.compareAndSet(null, reply));
                                        }
                                        if (targetFifo.size() == 4) {
                                            receivedAll.complete(null);
                                        }
                                    } catch (Throwable error) {
                                        targetFailure.compareAndSet(null, error);
                                        receivedAll.completeExceptionally(error);
                                    } finally {
                                        parts.forEach(Message::close);
                                    }
                                    return true;
                                }
                            });

            AtomicInteger callerFailures = new AtomicInteger();
            ZLinkJavaRawSpotNode sourceSpots = (ZLinkJavaRawSpotNode) source.spotNode();
            caller.spotNode()
                    .rememberActorAuthority(
                            sourceRoute.actor(),
                            sourceRoute.authorityOwnerGeneration(),
                            sourceRoute.ownerLeaseGeneration(),
                            sourceRoute.targetNodeGeneration());
            for (int index = 0; index < 3; index++) {
                List<Message> parts =
                        List.of(
                                Message.from(
                                        ZLinkStreamHeaderCodec.encode(
                                                new ZLinkStreamHeader(
                                                        "RelocatedPacket",
                                                        Map.of(),
                                                        Optional.empty()))),
                                Message.from("suffix-" + index));
                try {
                    caller.spotNode()
                            .sendToActorAsync(sourceRoute, parts)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS);
                } finally {
                    parts.forEach(Message::close);
                }
            }

            CompletionStage<List<Message>> pendingReply;
            List<Message> requestParts =
                    List.of(
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "RelocatedRequest",
                                                    Map.of(),
                                                    Optional.empty()))),
                            Message.from("request-suffix"));
            pendingReply =
                    caller.spotNode()
                            .requestToActor(
                                    sourceRoute,
                                    requestParts,
                                    SendFlags.DONT_WAIT,
                                    Duration.ofSeconds(3),
                                    null);
            pendingReply.whenComplete(
                    (replies, error) ->
                            receivedAll.completeExceptionally(
                                    error == null
                                            ? new AssertionError(
                                                    "request completed before target ingress")
                                            : error));
            requestParts.forEach(Message::close);
            receivedAll.get(3, TimeUnit.SECONDS);
            assertFalse(
                    pendingReply.toCompletableFuture().isDone(),
                    "the source must retain the reply route while target ingress is staged");
            targetRequestReply.get().accept(List.of(Message.from("target-staged-reply")));
            List<Message> forwardedReply =
                    pendingReply.toCompletableFuture().get(3, TimeUnit.SECONDS);
            try {
                assertEquals("target-staged-reply", forwardedReply.getFirst().toUtf8String());
            } finally {
                forwardedReply.forEach(Message::close);
            }
            for (int index = 0; index < 2; index++) {
                var header =
                        new ZLinkServiceM6BWireCodec.SpotMessage(
                                false, null, 201, index + 1, 0, "caller-spot", sourceSpotRoute);
                List<Message> parts =
                        List.of(
                                Message.from(
                                        ZLinkStreamHeaderCodec.encode(
                                                new ZLinkStreamHeader(
                                                        "RelocatedSpotPacket",
                                                        Map.of(),
                                                        Optional.empty()))),
                                Message.from("spot-suffix-" + index));
                boolean accepted =
                        sourceSpots.enqueueRemoteSpotLazy(
                                new ZLinkInternalMeshNode.PeerAuthorityFence(
                                        callerRid, 9, "caller-owner", 7),
                                header,
                                MetadataFrame.getDefaultInstance(),
                                () -> null,
                                0,
                                parts,
                                null,
                                null,
                                ignored -> callerFailures.incrementAndGet());
                if (!accepted) {
                    parts.forEach(Message::close);
                }
                assertTrue(accepted, "the exact old Spot route must reroute without rejection");
            }
            receivedSpots.get(3, TimeUnit.SECONDS);
            assertEquals(List.of("suffix-0", "suffix-1", "suffix-2", "request-suffix"), targetFifo);
            assertEquals(List.of("spot-suffix-0", "spot-suffix-1"), targetSpotFifo);
            assertEquals(0, callerFailures.get());
            assertNull(targetFailure.get());
        }
    }

    @Test
    void postCutActorRedirectReachesTheRelocationForwardExactlyOnce() throws Exception {
        String endpoint = "inproc://jvm-postcut-target-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-postcut-source");
        RoutingId targetRid = RoutingId.from("jvm-postcut-target");
        RoutingId callerRid = RoutingId.from("jvm-postcut-caller");
        try (var context = Zlink.createContext();
                var source = new ZLinkJavaRawMeshNode(context, "mesh");
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-postcut-source-" + System.nanoTime());
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            source.start();
            target.start();
            acceptExactSource(target, sourceRid, source.lifecycleGeneration());
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            ZLinkJavaRawSpotNode sourceSpots = (ZLinkJavaRawSpotNode) source.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = sourceSpots.createActor("moving-actor", 7, create);
            }
            sourceSpots.rememberActorAuthority(actor, 11, 3, sourceSpots.localNodeGeneration());
            var sourceRoute =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, source.lifecycleGeneration(), 11, 3);
            var targetRoute =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            new ZLinkBackendActorRef(targetRid, "moving-actor", 7),
                            target.lifecycleGeneration(),
                            12,
                            5);

            List<String> targetFifo = new CopyOnWriteArrayList<>();
            CompletableFuture<Void> received = new CompletableFuture<>();
            AtomicReference<Throwable> targetFailure = new AtomicReference<>();
            target.spotNode()
                    .setRelocationStagingIngressHandler(
                            new ZLinkInternalSpotNode.RelocationStagingIngressHandler() {
                                @Override
                                public boolean handleSpot(
                                        ZLinkInternalMeshNode.PeerAuthorityFence peer,
                                        ZLinkServiceM6BWireCodec.SpotMessage header,
                                        MetadataFrame metadata,
                                        java.util.function.Supplier<WireRecord> acceptedRecord,
                                        int acceptedRecordSizeHint,
                                        List<Message> parts,
                                        String contentType,
                                        java.util.function.Consumer<List<Message>> reply,
                                        java.util.function.Consumer<Throwable> failure) {
                                    parts.forEach(Message::close);
                                    return true;
                                }

                                @Override
                                public boolean handleActor(
                                        ZLinkInternalMeshNode.PeerAuthorityFence peer,
                                        ZLinkServiceM6BWireCodec.ActorMessage header,
                                        java.util.function.Supplier<WireRecord> acceptedRecord,
                                        List<Message> parts,
                                        String contentType,
                                        java.util.function.Consumer<List<Message>> reply,
                                        java.util.function.Consumer<Throwable> failure) {
                                    try {
                                        assertEquals(targetRoute, header.target());
                                        targetFifo.add(parts.getLast().toUtf8String());
                                        received.complete(null);
                                    } catch (Throwable error) {
                                        targetFailure.compareAndSet(null, error);
                                        received.completeExceptionally(error);
                                    } finally {
                                        parts.forEach(Message::close);
                                    }
                                    return true;
                                }
                            });

            //  The dispatch handler stands in for the Spot runtime: it grabs
            //  the post-cut re-route hook the ingress installed, and the
            //  forward only appears after ingress already passed its lookup -
            //  exactly the cut-versus-enqueue interleaving under test.
            AtomicReference<Boolean> redirected = new AtomicReference<>();
            AtomicInteger redirectCalls = new AtomicInteger();
            ZLinkBackendSpot sourceSpot = sourceSpots.entrySpot();
            sourceSpot.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE
                                || info.actorMessages().isEmpty()) {
                            return;
                        }
                        var header = info.actorMessages().get(0);
                        var payload = info.actorMessages().get(1);
                        var redirect = header.relocationRedirect();
                        assertNotNull(
                                redirect, "the mesh ingress must install a post-cut re-route hook");
                        installActorFollow(source.spotNode(), sourceRoute, targetRoute);
                        redirectCalls.incrementAndGet();
                        redirected.set(redirect.redirect(header.message(), payload.message()));
                        info.actorMessages()
                                .forEach(
                                        systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendActorReceived
                                                ::close);
                    });

            var wireHeader =
                    new ZLinkServiceM6BWireCodec.ActorMessage(false, null, null, sourceRoute);
            List<Message> parts =
                    List.of(
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "RelocatedPacket",
                                                    Map.of(),
                                                    Optional.empty()))),
                            Message.from("post-cut-suffix"));
            AtomicInteger callerFailures = new AtomicInteger();
            boolean accepted =
                    sourceSpots.enqueueRemoteActor(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    callerRid, 9, "caller-owner", 7),
                            wireHeader,
                            () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {1}),
                            parts,
                            null,
                            null,
                            ignored -> callerFailures.incrementAndGet());
            assertTrue(accepted);

            received.get(3, TimeUnit.SECONDS);
            assertNull(targetFailure.get());
            assertEquals(1, redirectCalls.get());
            assertTrue(redirected.get(), "an installed forward must accept the post-cut arrival");
            assertEquals(List.of("post-cut-suffix"), targetFifo);
            Thread.sleep(200);
            assertEquals(
                    0,
                    callerFailures.get(),
                    "a redirected arrival must not also raise a stale terminal");
        }
    }

    @Test
    void unavailableActorIngressReportsOneTerminalWithoutSilentDrop() throws Exception {
        assertActorDispatchFailureTerminal(
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE, "actor placement unavailable"));
    }

    @Test
    void closedActorIngressReportsOneTerminalWithoutSilentDrop() throws Exception {
        assertActorDispatchFailureTerminal(new IllegalStateException("target Spot is closed"));
    }

    @Test
    void declinedRelocationStageFallsThroughBoundActorAdmissionExactlyOnce() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-published-stage-target-" + System.nanoTime());
            RoutingId sourceRid = RoutingId.from("jvm-published-stage-source-" + System.nanoTime());
            RoutingId sessionRid =
                    RoutingId.from("jvm-published-stage-session-" + System.nanoTime());
            var records = new CopyOnWriteArrayList<String>();
            var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
            var previousLevel = logger.getLevel();
            var logHandler =
                    new Handler() {
                        public void publish(LogRecord record) {
                            records.add(record.getMessage());
                        }

                        public void flush() {}

                        public void close() {}
                    };
            logger.addHandler(logHandler);
            logger.setLevel(Level.ALL);
            try {
                node.setRoutingId(nodeRid);
                node.setBind("inproc://jvm-published-stage-" + System.nanoTime());
                var dispatchOptions = new ZLinkDispatchOptionsRegistration();
                dispatchOptions.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
                node.setDispatchErrorReporter(
                        new ZLinkDispatchErrorReporter(
                                dispatchOptions,
                                ZLinkHandlerActivator.reflection(),
                                Runnable::run));
                node.start();

                ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
                ZLinkBackendActorRef actor;
                try (Message create = Message.from("create")) {
                    actor = spots.createActor("published-actor", 4, create);
                }
                spots.rememberActorAuthority(actor, 8, 23, spots.localNodeGeneration());
                var route =
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                actor, node.lifecycleGeneration(), 8, 23);
                assertTrue(
                        acceptRemoteStreamBinding(
                                spots,
                                sourceRid,
                                11,
                                "source-owner",
                                12,
                                new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                        1, route, sessionRid, true, 33)));

                AtomicInteger stagingCalls = new AtomicInteger();
                var stagedSequences = new CopyOnWriteArrayList<Long>();
                spots.setRelocationStagingIngressHandler(
                        new ZLinkInternalSpotNode.RelocationStagingIngressHandler() {
                            @Override
                            public boolean handleSpot(
                                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                                    ZLinkServiceM6BWireCodec.SpotMessage header,
                                    MetadataFrame metadata,
                                    java.util.function.Supplier<WireRecord> acceptedRecord,
                                    int acceptedRecordSizeHint,
                                    List<Message> parts,
                                    String contentType,
                                    java.util.function.Consumer<List<Message>> reply,
                                    java.util.function.Consumer<Throwable> failure) {
                                return false;
                            }

                            @Override
                            public boolean handleActor(
                                    ZLinkInternalMeshNode.PeerAuthorityFence source,
                                    ZLinkServiceM6BWireCodec.ActorMessage header,
                                    java.util.function.Supplier<WireRecord> acceptedRecord,
                                    List<Message> parts,
                                    String contentType,
                                    java.util.function.Consumer<List<Message>> reply,
                                    java.util.function.Consumer<Throwable> failure) {
                                assertEquals(sourceRid, source.sourceNodeRid());
                                assertEquals(11, source.sourceNodeGeneration());
                                assertEquals("source-owner", source.ownerId());
                                assertEquals(12, source.ownerLeaseGeneration());
                                assertEquals(route, header.target());
                                stagedSequences.add(header.boundSession().sourceSessionSequence());
                                acceptedRecord.get();
                                stagingCalls.incrementAndGet();
                                return false;
                            }
                        });
                AtomicInteger dispatches = new AtomicInteger();
                CompletableFuture<Void> dispatched = new CompletableFuture<>();
                CompletableFuture<Void> dispatchedTwice = new CompletableFuture<>();
                spots.entrySpot()
                        .onDispatchEvent(
                                info -> {
                                    if (info.event()
                                            != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                                        return;
                                    }
                                    int count = dispatches.incrementAndGet();
                                    info.actorMessages().forEach(ZLinkBackendActorReceived::close);
                                    dispatched.complete(null);
                                    if (count == 2) dispatchedTwice.complete(null);
                                });
                var header =
                        new ZLinkServiceM6BWireCodec.ActorMessage(
                                false,
                                null,
                                null,
                                route,
                                new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 33, 24));
                AtomicInteger replies = new AtomicInteger();
                AtomicInteger failures = new AtomicInteger();
                Message first = Message.from("first-post-move");
                boolean accepted =
                        spots.enqueueRemoteActor(
                                new ZLinkInternalMeshNode.PeerAuthorityFence(
                                        sourceRid, 11, "source-owner", 12),
                                header,
                                () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {1}),
                                List.of(first),
                                null,
                                ignored -> replies.incrementAndGet(),
                                ignored -> failures.incrementAndGet());
                if (!accepted) {
                    first.close();
                }
                assertTrue(accepted);
                dispatched.get(1, TimeUnit.SECONDS);

                try (Message duplicate = Message.from("duplicate")) {
                    assertTrue(
                            spots.enqueueRemoteActor(
                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                            sourceRid, 11, "source-owner", 12),
                                    header,
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {2}),
                                    List.of(duplicate),
                                    null,
                                    "stale-send",
                                    ignored -> replies.incrementAndGet(),
                                    ignored -> failures.incrementAndGet(),
                                    () -> {}));
                }
                AtomicReference<Throwable> requestFailure = new AtomicReference<>();
                var staleRequest =
                        new ZLinkServiceM6BWireCodec.ActorMessage(
                                true,
                                88L,
                                null,
                                route,
                                new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 33, 24));
                try (Message duplicateRequest = Message.from("duplicate-request")) {
                    assertTrue(
                            spots.enqueueRemoteActor(
                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                            sourceRid, 11, "source-owner", 12),
                                    staleRequest,
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {3}),
                                    List.of(duplicateRequest),
                                    null,
                                    "stale-request",
                                    ignored -> replies.incrementAndGet(),
                                    requestFailure::set,
                                    () -> {}));
                }
                assertInstanceOf(ZLinkFrameworkException.class, requestFailure.get());
                assertEquals(
                        ZLinkFrameworkErrorKind.INVALID_OPERATION,
                        ((ZLinkFrameworkException) requestFailure.get()).kind());
                try (Message reverse = Message.from("reverse")) {
                    var reverseHeader =
                            new ZLinkServiceM6BWireCodec.ActorMessage(
                                    false,
                                    null,
                                    null,
                                    route,
                                    new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                            sessionRid, 33, 23));
                    assertTrue(
                            spots.enqueueRemoteActor(
                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                            sourceRid, 11, "source-owner", 12),
                                    reverseHeader,
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {4}),
                                    List.of(reverse),
                                    null,
                                    "reverse-send",
                                    ignored -> replies.incrementAndGet(),
                                    ignored -> failures.incrementAndGet(),
                                    () -> {}));
                }
                try (Message increasing = Message.from("increasing")) {
                    var increasingHeader =
                            new ZLinkServiceM6BWireCodec.ActorMessage(
                                    false,
                                    null,
                                    null,
                                    route,
                                    new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                            sessionRid, 33, 25));
                    assertTrue(
                            spots.enqueueRemoteActor(
                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                            sourceRid, 11, "source-owner", 12),
                                    increasingHeader,
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {5}),
                                    List.of(increasing),
                                    null,
                                    "increasing-send",
                                    ignored -> replies.incrementAndGet(),
                                    ignored -> failures.incrementAndGet(),
                                    () -> {}));
                }
                dispatchedTwice.get(1, TimeUnit.SECONDS);
                systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
                assertTrue(
                        records.stream()
                                .anyMatch(
                                        record ->
                                                record.contains("event_id=zlink.dispatch_error")
                                                        && record.contains("reason=stale_target")
                                                        && record.contains("action=reply_error")));
                assertTrue(records.stream().anyMatch(record -> record.contains("phase=dropped")));
                assertTrue(
                        records.stream()
                                .anyMatch(
                                        record ->
                                                record.contains("phase=dropped")
                                                        && record.contains("packet=stale-send")
                                                        && record.contains(
                                                                "source_rid=" + sourceRid)
                                                        && record.contains(
                                                                "session=" + sessionRid)));
                assertTrue(
                        records.stream()
                                .anyMatch(
                                        record ->
                                                record.contains("event_id=zlink.dispatch_error")
                                                        && record.contains("packet=stale-request")
                                                        && record.contains(
                                                                "source_rid=" + sourceRid)
                                                        && record.contains(
                                                                "session=" + sessionRid)));
                assertEquals(5, stagingCalls.get());
                assertEquals(List.of(24L, 24L, 24L, 23L, 25L), stagedSequences);
                assertEquals(2, dispatches.get());
                assertEquals(0, replies.get());
                assertEquals(0, failures.get());
            } finally {
                logger.removeHandler(logHandler);
                logger.setLevel(previousLevel);
            }
        }
    }

    private static void assertActorDispatchFailureTerminal(RuntimeException dispatchFailure)
            throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-actor-dispatch-failure-" + System.nanoTime());
            RoutingId callerRid = RoutingId.from("jvm-actor-dispatch-caller-" + System.nanoTime());
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-actor-dispatch-failure-" + System.nanoTime());
            node.start();
            installLocalActorAuthority(node);

            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = spots.createActor("dispatch-failure-actor", create);
            }
            spots.rememberActorAuthority(actor, 11, 3, spots.localNodeGeneration());
            spots.entrySpot()
                    .onDispatchEvent(
                            new ZLinkInternalAsyncSpotDispatchHandler() {
                                @Override
                                public CompletionStage<Void> handleAsync(
                                        systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendSpotDispatchInfo
                                                info) {
                                    info.actorMessages().forEach(ZLinkBackendActorReceived::close);
                                    return CompletableFuture.failedFuture(dispatchFailure);
                                }

                                @Override
                                public CompletionStage<Void> handleActor(
                                        List<ZLinkBackendActorReceived> messages,
                                        CompletableFuture<Void> admission) {
                                    messages.forEach(ZLinkBackendActorReceived::close);
                                    return CompletableFuture.failedFuture(dispatchFailure);
                                }
                            });

            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 11, 3);
            var header = new ZLinkServiceM6BWireCodec.ActorMessage(true, 91L, null, route);
            AtomicInteger failures = new AtomicInteger();
            AtomicInteger replies = new AtomicInteger();
            CompletableFuture<Throwable> terminal = new CompletableFuture<>();
            List<Message> remoteParts = List.of(Message.from("header"), Message.from("payload"));
            assertTrue(
                    spots.enqueueRemoteActor(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    callerRid, 7, "caller-owner", 5),
                            header,
                            () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {1}),
                            remoteParts,
                            null,
                            replyParts -> {
                                replies.incrementAndGet();
                                replyParts.forEach(Message::close);
                            },
                            failure -> {
                                failures.incrementAndGet();
                                terminal.complete(failure);
                            }));

            assertEquals(dispatchFailure, terminal.get(1, TimeUnit.SECONDS));
            Thread.sleep(50);
            assertEquals(1, failures.get());
            assertEquals(0, replies.get());

            try (Message lateReply = Message.from("late")) {
                spots.replyActorNoBind(actor, callerRid, null, 1, 1, List.of(lateReply));
            }
            assertEquals(0, replies.get(), "a failed request must remove its pending reply route");

            AtomicInteger localTerminals = new AtomicInteger();
            CompletionStage<Void> local;
            try (Message payload = Message.from("local-send")) {
                local = spots.sendToActorAsync(actorRoute(node, actor), List.of(payload));
            }
            ExecutionException localFailure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    local.whenComplete(
                                                    (ignored, failure) ->
                                                            localTerminals.incrementAndGet())
                                            .toCompletableFuture()
                                            .get(1, TimeUnit.SECONDS));
            assertEquals(dispatchFailure, localFailure.getCause());
            assertEquals(1, localTerminals.get());

            CompletionStage<List<Message>> localRequest;
            try (Message payload = Message.from("local-request")) {
                localRequest =
                        spots.requestToActor(
                                actorRoute(node, actor),
                                List.of(payload),
                                SendFlags.DONT_WAIT,
                                Duration.ofSeconds(1),
                                null);
            }
            ExecutionException requestFailure =
                    assertThrows(
                            ExecutionException.class,
                            () -> localRequest.toCompletableFuture().get(1, TimeUnit.SECONDS));
            assertEquals(dispatchFailure, requestFailure.getCause());
        }
    }

    @Test
    void staleActorRelayOwnsPartsAndAdmissionLeaseAtTheInfrastructureBoundary() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-relay-target");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-relay-source");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-relay-target-" + System.nanoTime());
            node.start();
            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef current;
            try (Message create = Message.from("create")) {
                current = spots.createActor("relay-actor", 2, create);
            }

            var stale =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendActorRef(nodeRid, "relay-actor", 1),
                                    node.lifecycleGeneration(),
                                    1,
                                    1),
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                    RoutingId.from("relay-session"), 3, 7));
            AtomicBoolean callbackCalled = new AtomicBoolean();
            AtomicBoolean failureCalled = new AtomicBoolean();
            spots.setMessageFollowRelayHandler(
                    (sourceNodeRid,
                            sourceNodeGeneration,
                            header,
                            acceptedJournalRecord,
                            parts,
                            contentType,
                            reply,
                            failure,
                            terminalRelease) -> {
                        assertEquals(sourceRid, sourceNodeRid);
                        assertEquals(9, sourceNodeGeneration);
                        assertEquals(stale, header);
                        assertEquals("application/json", contentType);
                        assertEquals(2, parts.size());
                        callbackCalled.set(true);
                        parts.forEach(Message::close);
                        terminalRelease.run();
                        return true;
                    });

            List<Message> parts =
                    List.of(
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "RelayReq", Map.of(), Optional.empty()))),
                            Message.from("payload"));
            boolean accepted =
                    spots.enqueueRemoteActor(
                            sourceRid,
                            9,
                            stale,
                            (WireRecord) null,
                            parts,
                            "application/json",
                            null,
                            ignored -> failureCalled.set(true));

            assertTrue(accepted);
            assertTrue(callbackCalled.get());
            assertFalse(failureCalled.get());
            assertEquals("relay-actor", current.actorId());
        }
    }

    @Test
    void retainedMessageFollowFenceMismatchCannotFallBackToTheRetiredActor() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-follow-retired");
            RoutingId callerRid = RoutingId.from("jvm-m6b-follow-caller");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-follow-retired-" + System.nanoTime());
            node.start();

            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = spots.createActor("follow-retired-actor", create);
            }
            spots.rememberActorAuthority(actor, 11, 3, spots.localNodeGeneration());

            AtomicInteger relayAttempts = new AtomicInteger();
            AtomicInteger localDispatches = new AtomicInteger();
            spots.setMessageFollowRelayHandler(
                    (sourceNodeRid,
                            sourceNodeGeneration,
                            header,
                            acceptedJournalRecord,
                            parts,
                            contentType,
                            reply,
                            failure,
                            terminalRelease) -> {
                        relayAttempts.incrementAndGet();
                        return false;
                    });
            spots.entrySpot()
                    .onDispatchEvent(
                            info -> {
                                if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                                    localDispatches.incrementAndGet();
                                    info.actorMessages()
                                            .forEach(
                                                    systems.zlink.framework.runtime.internal.backend
                                                                    .ZLinkBackendActorReceived
                                                            ::close);
                                }
                            });

            var wrongLease =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    actor, node.lifecycleGeneration(), 11, 4));
            try (Message packet =
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "FollowedPacket",
                                                    Map.of(),
                                                    Optional.empty())));
                    Message payload = Message.from("stale-payload")) {
                assertFalse(
                        spots.enqueueRemoteActor(
                                callerRid,
                                7,
                                wrongLease,
                                (WireRecord) null,
                                List.of(packet, payload),
                                "application/json",
                                null,
                                ignored -> {}));
            }

            assertEquals(1, relayAttempts.get());
            assertEquals(0, localDispatches.get());

            var currentLease =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false,
                            null,
                            null,
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    actor, node.lifecycleGeneration(), 11, 3));
            try (Message packet =
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "CurrentPacket", Map.of(), Optional.empty())));
                    Message payload = Message.from("current-payload")) {
                assertTrue(
                        spots.enqueueRemoteActor(
                                callerRid,
                                7,
                                currentLease,
                                (WireRecord) null,
                                List.of(packet, payload),
                                "application/json",
                                null,
                                ignored -> {}));
            }
            assertEquals(2, relayAttempts.get());
            assertEquals(1, localDispatches.get());
        }
    }

    @Test
    void spotRequestPublishesOnlyTheFirstTerminalReply() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-request-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-request-source");
            RoutingId targetRid = RoutingId.from("jvm-m6b-request-target");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot(sourceRid.toString());
            ZLinkBackendSpot target = node.spotNode().createSpot(targetRid.toString());
            AtomicInteger callbackCount = new AtomicInteger();
            CompletableFuture<ZLinkBackendReceived> completion;
            target.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            return;
                        }
                        try (var received = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                                Message first = Message.from("first");
                                Message late = Message.from("late")) {
                            received.reply(List.of(first));
                            received.reply(List.of(late));
                        }
                    });

            try (Message request = Message.from("request")) {
                completion =
                        submitSpotRequest(
                                        node.operationRegistry(),
                                        Duration.ofSeconds(1),
                                        operation ->
                                                source.requestToSpot(
                                                        nodeRid,
                                                        targetRid.toString(),
                                                        target.lifecycleGeneration(),
                                                        0,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(request),
                                                        node.operationRegistry(),
                                                        operation,
                                                        Function.identity(),
                                                        null))
                                .toCompletableFuture();
            }

            try (ZLinkBackendReceived received = completion.get(1, TimeUnit.SECONDS)) {
                callbackCount.incrementAndGet();
                assertEquals("first", received.parts().getFirst().toUtf8String());
            }
            Thread.sleep(20);
            assertEquals(1, callbackCount.get());
        }
    }

    @Test
    void unansweredSpotRequestTerminatesAtDeadline() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-timeout-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-timeout-source");
            RoutingId targetRid = RoutingId.from("jvm-m6b-timeout-target");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot(sourceRid.toString());
            ZLinkBackendSpot target = node.spotNode().createSpot(targetRid.toString());
            CompletableFuture<ZLinkBackendReceived> result;

            try (Message request = Message.from("request")) {
                result =
                        submitSpotRequest(
                                        node.operationRegistry(),
                                        Duration.ofMillis(20),
                                        operation ->
                                                source.requestToSpot(
                                                        nodeRid,
                                                        targetRid.toString(),
                                                        target.lifecycleGeneration(),
                                                        0,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(request),
                                                        node.operationRegistry(),
                                                        operation,
                                                        Function.identity(),
                                                        null))
                                .toCompletableFuture();
            }

            ExecutionException failure =
                    assertThrows(ExecutionException.class, () -> result.get(1, TimeUnit.SECONDS));
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, failure.getCause()).kind());
            try (var queued = target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                assertNotNull(queued);
            }
        }
    }

    @Test
    void remoteSpotSendAndRequestUseTheExactRouteFence() throws Exception {
        remoteSpotSendAndRequestUseTheExactRouteFence(false);
    }

    @Test
    void remoteSpotRequestContinuesTheRegisteredSourceEntry() throws Exception {
        remoteSpotSendAndRequestUseTheExactRouteFence(true);
    }

    private void remoteSpotSendAndRequestUseTheExactRouteFence(boolean registered)
            throws Exception {
        String endpoint = "inproc://jvm-m6b-remote-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-remote-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-remote-right");
        RoutingId targetRid = RoutingId.from("jvm-m6b-remote-target");
        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            context.options().autoHwmEnabled(false);
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-remote-right-" + System.nanoTime());
            left.start();
            right.start();
            acceptExactSource(left, rightRid, right.lifecycleGeneration());
            right.connectPeer(endpoint, leftRid);
            awaitAdmitted(right);
            ZLinkBackendSpot source = right.spotNode().createSpot("jvm-m6b-remote-source");
            ZLinkBackendSpot target = left.spotNode().createSpot(targetRid.toString());
            target.rememberSpotAuthority(
                    leftRid, targetRid.toString(), target.lifecycleGeneration(), 77, 1);
            source.rememberSpotAuthority(
                    leftRid, targetRid.toString(), target.lifecycleGeneration(), 77, 1);
            CompletableFuture<String> sent = new CompletableFuture<>();
            AtomicReference<ZLinkBackendReceived> retainedRoute = new AtomicReference<>();
            CompletableFuture<ZLinkBackendReceived> firstRequest = new CompletableFuture<>();
            AtomicInteger handlerCalls = new AtomicInteger();
            target.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            return;
                        }
                        ZLinkBackendReceived received =
                                target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                        handlerCalls.incrementAndGet();
                        String value = received.parts().getLast().toUtf8String();
                        if (received.requestSeq().isPresent()) {
                            if (firstRequest.complete(received)) {
                                return;
                            }
                            try (received) {
                                try (Message reply = Message.from("remote-reply")) {
                                    received.reply(List.of(reply));
                                }
                            }
                        } else {
                            retainedRoute.set(received);
                            sent.complete(value);
                        }
                    });

            try (Message message = Message.from("remote-send")) {
                source.sendToSpot(
                                leftRid,
                                targetRid.toString(),
                                target.lifecycleGeneration(),
                                left.lifecycleGeneration(),
                                List.of(message))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            assertEquals("remote-send", sent.get(2, TimeUnit.SECONDS));
            awaitOutstandingApplicationLease(context, 0L);
            retainedRoute.getAndSet(null).close();
            awaitOutstandingApplicationLease(context, 0L);

            CompletableFuture<ZLinkBackendReceived> reply;
            try (var caller =
                    new systems.zlink.framework.runtime.internal.service
                            .ZLinkServiceOperationRegistry()) {
                UUID operationId =
                        systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                                .next();
                var operation =
                        ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                                operationId);
                var handoff = new CompletableFuture<ZLinkBackendReceived>();
                var envelope =
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.create(
                                1,
                                "orders",
                                "request",
                                "application/json",
                                null,
                                Map.of(),
                                null,
                                operationId);
                try (Message header =
                                systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                                        .encodeHeader(envelope);
                        Message message = Message.from("remote-request")) {
                    if (registered) {
                        reply =
                                caller.submit(
                                        operation,
                                        Duration.ofSeconds(2),
                                        () -> handoff,
                                        ZLinkBackendReceived::close);
                        source.requestToSpot(
                                        leftRid,
                                        targetRid.toString(),
                                        target.lifecycleGeneration(),
                                        left.lifecycleGeneration(),
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(header, message),
                                        caller,
                                        operation,
                                        Function.identity(),
                                        null)
                                .whenComplete(
                                        (received, failure) -> {
                                            if (failure != null)
                                                handoff.completeExceptionally(failure);
                                            else handoff.complete(received);
                                        });
                    } else {
                        reply =
                                caller.submit(
                                        operation,
                                        Duration.ofSeconds(2),
                                        () ->
                                                source.requestToSpot(
                                                        leftRid,
                                                        targetRid.toString(),
                                                        target.lifecycleGeneration(),
                                                        left.lifecycleGeneration(),
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(header, message),
                                                        caller,
                                                        operation,
                                                        Function.identity(),
                                                        null),
                                        ZLinkBackendReceived::close);
                    }
                }
                ZLinkBackendReceived pending = firstRequest.get(2, TimeUnit.SECONDS);
                assertEquals(1, caller.pendingCount());
                if (registered) {
                    assertTrue(caller.isPending(operationId));
                }
                var meshRegistry = right.operationRegistry();
                assertEquals(0, meshRegistry.pendingCount());
                assertEquals(
                        envelope.correlationId(),
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.decodeHeader(
                                        pending.parts().getFirst(), false)
                                .correlationId());
                try (pending;
                        Message response = Message.from("remote-reply")) {
                    pending.reply(List.of(response));
                }
                try (ZLinkBackendReceived received = reply.get(2, TimeUnit.SECONDS)) {
                    assertEquals("remote-reply", received.parts().getFirst().toUtf8String());
                }
                assertEquals(0, caller.pendingCount());
            }
            assertEquals(2, handlerCalls.get());

            long staleGeneration = target.lifecycleGeneration() + 1;
            source.rememberSpotAuthority(leftRid, targetRid.toString(), staleGeneration, 77, 1);
            try (Message message = Message.from("remote-stale-address")) {
                reply =
                        submitSpotRequest(
                                        right.operationRegistry(),
                                        Duration.ofSeconds(2),
                                        operation ->
                                                source.requestToSpot(
                                                        leftRid,
                                                        targetRid.toString(),
                                                        staleGeneration,
                                                        left.lifecycleGeneration(),
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(message),
                                                        right.operationRegistry(),
                                                        operation,
                                                        Function.identity(),
                                                        null))
                                .toCompletableFuture();
            }
            try (ZLinkBackendReceived received = reply.get(2, TimeUnit.SECONDS)) {
                assertEquals("remote-reply", received.parts().getFirst().toUtf8String());
            }
            assertEquals(3, handlerCalls.get());

            left.setPeerAuthorityResolver(
                    (meshName, candidateRid, candidateGeneration) ->
                            CompletableFuture.completedFuture(
                                    candidateRid.equals(leftRid)
                                            ? Optional.of(
                                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                            leftRid,
                                                            candidateGeneration,
                                                            "target-owner",
                                                            1))
                                            : Optional.empty()));
            CompletableFuture<ZLinkBackendReceived> stale;
            try (Message message = Message.from("stale-source")) {
                stale =
                        submitSpotRequest(
                                        right.operationRegistry(),
                                        Duration.ofSeconds(2),
                                        operation ->
                                                source.requestToSpot(
                                                        leftRid,
                                                        targetRid.toString(),
                                                        target.lifecycleGeneration(),
                                                        left.lifecycleGeneration(),
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(message),
                                                        right.operationRegistry(),
                                                        operation,
                                                        Function.identity(),
                                                        null))
                                .toCompletableFuture();
            }
            try (ZLinkBackendReceived received = stale.get(2, TimeUnit.SECONDS)) {
                // Session·Actor binding §4: a sender without a live descriptor ends Unavailable.
                assertEquals(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        received.result().toFrameworkErrorKind(received.failureCode()));
            }
            assertEquals(3, handlerCalls.get());
        }
    }

    @Test
    void remoteSpotNativeFramesPreserveLargeMultipartPayloads() throws Exception {
        String endpoint = "inproc://jvm-m6b-native-spot-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-native-spot-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-native-spot-right");
        String targetSpotId = "jvm-m6b-native-spot-target";
        var sendFields = Map.of("trace", "1357" + "s".repeat(936));
        var requestFields = Map.of("trace", "2468" + "r".repeat(936));
        MetadataFrame sendMetadata = ZLinkApplicationMetadata.copyOf(sendFields).frame();
        MetadataFrame requestMetadata = ZLinkApplicationMetadata.copyOf(requestFields).frame();
        byte[] sendHead =
                ZLinkChannelEnvelope.encodeHeaderBytes(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                "events",
                                "Packet",
                                "application/json",
                                null,
                                sendFields,
                                null));
        byte[] sendBody = payloadBytes(4_096, 17);
        byte[] requestHead =
                ZLinkChannelEnvelope.encodeHeaderBytes(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_REQUEST,
                                "events",
                                "Packet",
                                "application/json",
                                null,
                                requestFields,
                                null));
        byte[] requestBody = payloadBytes(4_096, 29);
        byte[] replyHead = payloadBytes(1_024, 31);
        byte[] replyBody = payloadBytes(4_096, 37);

        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            context.options().autoHwmEnabled(false);
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-native-spot-right-" + System.nanoTime());
            left.start();
            right.start();
            acceptExactSource(left, rightRid, right.lifecycleGeneration());
            right.connectPeer(endpoint, leftRid);
            awaitAdmitted(right);

            ZLinkBackendSpot source = right.spotNode().createSpot("source");
            ZLinkBackendSpot target = left.spotNode().createSpot(targetSpotId);
            target.rememberSpotAuthority(
                    leftRid, targetSpotId, target.lifecycleGeneration(), 77, 1);
            source.rememberSpotAuthority(
                    leftRid, targetSpotId, target.lifecycleGeneration(), 77, 1);

            CompletableFuture<ZLinkBackendReceived> sent = new CompletableFuture<>();
            CompletableFuture<ZLinkBackendReceived> requested = new CompletableFuture<>();
            target.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
                            return;
                        }
                        ZLinkBackendReceived received =
                                target.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
                        if (received == null) {
                            return;
                        }
                        CompletableFuture<ZLinkBackendReceived> destination =
                                received.requestSeq().isPresent() ? requested : sent;
                        if (!destination.complete(received)) {
                            received.close();
                        }
                    });

            try (Message head = Message.from(sendHead);
                    Message body = Message.from(sendBody)) {
                source.sendToSpot(
                                leftRid,
                                targetSpotId,
                                target.lifecycleGeneration(),
                                left.lifecycleGeneration(),
                                sendMetadata,
                                List.of(head, body))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            try (ZLinkBackendReceived received = sent.get(2, TimeUnit.SECONDS)) {
                assertEquals(
                        metadataFrame("trace", sendFields.get("trace")),
                        received.applicationMetadata());
                assertArrayEquals(sendHead, received.parts().get(0).toByteArray());
                assertArrayEquals(sendBody, received.parts().get(1).toByteArray());
            }

            CompletableFuture<ZLinkBackendReceived> reply;
            try (Message head = Message.from(requestHead);
                    Message body = Message.from(requestBody)) {
                reply =
                        submitSpotRequest(
                                        right.operationRegistry(),
                                        Duration.ofSeconds(2),
                                        operation ->
                                                source.requestToSpot(
                                                        leftRid,
                                                        targetSpotId,
                                                        target.lifecycleGeneration(),
                                                        left.lifecycleGeneration(),
                                                        requestMetadata,
                                                        List.of(head, body),
                                                        right.operationRegistry(),
                                                        operation,
                                                        Function.identity(),
                                                        null))
                                .toCompletableFuture();
            }
            try (ZLinkBackendReceived received = requested.get(2, TimeUnit.SECONDS);
                    Message head = Message.from(replyHead);
                    Message body = Message.from(replyBody)) {
                assertEquals(
                        metadataFrame("trace", requestFields.get("trace")),
                        received.applicationMetadata());
                assertArrayEquals(requestHead, received.parts().get(0).toByteArray());
                assertArrayEquals(requestBody, received.parts().get(1).toByteArray());
                received.reply(List.of(head, body));
            }
            try (ZLinkBackendReceived received = reply.get(2, TimeUnit.SECONDS)) {
                assertEquals(ZLinkBackendRequestResult.OK, received.result());
                assertArrayEquals(replyHead, received.parts().get(0).toByteArray());
                assertArrayEquals(replyBody, received.parts().get(1).toByteArray());
            }
        }
    }

    @Test
    void localActorRequestRunsOnItsOwningSpotAndRepliesOnce() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-actor-node");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid);
            node.start();
            installLocalActorAuthority(node);
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            return;
                        }
                        var received = info.actorMessages().getFirst();
                        try (Message reply = Message.from("actor-reply")) {
                            node.spotNode()
                                    .replyActorNoBind(
                                            received.actor(),
                                            received.sourceNodeRid(),
                                            received.sourceSessionRid(),
                                            received.requestId(),
                                            received.flags(),
                                            List.of(reply));
                        } finally {
                            info.actorMessages()
                                    .forEach(
                                            systems.zlink.framework.runtime.internal.backend
                                                            .ZLinkBackendActorReceived
                                                    ::close);
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("actor-local", create);
            }

            List<Message> reply;
            try (Message request = Message.from("actor-request")) {
                reply =
                        node.spotNode()
                                .requestToActor(
                                        actorRoute(node, actor),
                                        List.of(request),
                                        SendFlags.DONT_WAIT,
                                        Duration.ofSeconds(1),
                                        null)
                                .toCompletableFuture()
                                .get(1, TimeUnit.SECONDS);
            }
            try {
                assertEquals("actor-reply", reply.getFirst().toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            try (Message staleAddress = Message.from("stale-address")) {
                assertTrue(
                        node.spotNode()
                                .sendToActor(
                                        actorRoute(
                                                node,
                                                new ZLinkBackendActorRef(
                                                        nodeRid,
                                                        actor.actorId(),
                                                        actor.generation() + 1)),
                                        List.of(staleAddress),
                                        SendFlags.DONT_WAIT));
            }
        }
    }

    @Test
    void directActorAdmissionDistinguishesIncarnationFromOwner() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("recreated-admission"));
            node.setBind("inproc://recreated-admission-" + System.nanoTime());
            node.start();
            installLocalActorAuthority(node);
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef previous;
            try (var create = Message.from("create")) {
                previous = target.createActor("recreated", create);
            }
            target.rememberActorAuthority(previous, 41, 1, node.lifecycleGeneration());
            var cached = actorRoute(node, previous);
            target.destroyActor(previous, Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            ZLinkBackendActorRef current;
            try (var create = Message.from("create")) {
                current = target.createActor("recreated", previous.generation() + 1, create);
            }
            target.rememberActorAuthority(current, 42, 1, node.lifecycleGeneration());
            var source =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            node.routingId(), node.lifecycleGeneration(), "test-owner", 1);
            try (var payload = Message.from("same-incarnation")) {
                assertFalse(
                        target.enqueueRemoteActor(
                                source,
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false,
                                        null,
                                        null,
                                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                current, node.lifecycleGeneration(), 41, 1)),
                                List.of(payload),
                                ignored -> {}));
            }
            try (var payload = Message.from("previous-incarnation")) {
                assertTrue(
                        target.enqueueRemoteActor(
                                source,
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false, null, null, cached),
                                List.of(payload),
                                ignored -> {}));
            }
        }
    }

    @Test
    void acceptedActorRequestCanReplyAfterSourceOwnershipMoves() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-actor-reply-after-move");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid);
            node.start();
            installLocalActorAuthority(node);
            CompletableFuture<
                            systems.zlink.framework.runtime.internal.backend
                                    .ZLinkBackendActorReceived>
                    accepted = new CompletableFuture<>();
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            return;
                        }
                        accepted.complete(info.actorMessages().getFirst());
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("actor-reply-after-move", create);
            }

            CompletionStage<List<Message>> request;
            try (Message payload = Message.from("actor-request")) {
                request =
                        node.spotNode()
                                .requestToActor(
                                        actorRoute(node, actor),
                                        List.of(payload),
                                        SendFlags.DONT_WAIT,
                                        Duration.ofSeconds(2),
                                        null);
            }
            var received = accepted.get(1, TimeUnit.SECONDS);
            node.spotNode()
                    .destroyActor(actor, Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            try (received;
                    Message reply = Message.from("reply-after-move")) {
                node.spotNode()
                        .replyActorNoBind(
                                received.actor(),
                                received.sourceNodeRid(),
                                received.sourceSessionRid(),
                                received.requestId(),
                                received.flags(),
                                List.of(reply));
            }

            List<Message> reply = request.toCompletableFuture().get(1, TimeUnit.SECONDS);
            try {
                assertEquals("reply-after-move", reply.getFirst().toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void remoteActorRequestRunsOnTheCurrentOwningSpot() throws Exception {
        String endpoint = "inproc://jvm-m6b-actor-remote-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-actor-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-actor-right");
        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            context.options().autoHwmEnabled(false);
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-actor-right-" + System.nanoTime());
            left.start();
            right.start();
            acceptExactSource(left, rightRid, right.lifecycleGeneration());
            right.connectPeer(endpoint, leftRid);
            ZLinkBackendSpot entry = left.spotNode().entrySpot();
            CompletableFuture<
                            List<
                                    systems.zlink.framework.runtime.internal.backend
                                            .ZLinkBackendActorReceived>>
                    firstDispatch = new CompletableFuture<>();
            CompletableFuture<Void> firstHandling = new CompletableFuture<>();
            entry.onDispatchEvent(
                    new ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                                return CompletableFuture.completedFuture(null);
                            }
                            List<
                                            systems.zlink.framework.runtime.internal.backend
                                                    .ZLinkBackendActorReceived>
                                    received = info.actorMessages();
                            if (firstDispatch.complete(received)) {
                                // Spec 01-execution/02-handler-turn-and-execution-gate.ko.md:94 and
                                // 01-execution/08-messaging-hot-path.ko.md:216 keep the dispatch
                                // terminal after its reply operation.
                                return firstHandling;
                            }
                            var first = received.getFirst();
                            try (Message reply = Message.from("remote-actor-reply")) {
                                left.spotNode()
                                        .replyActorNoBind(
                                                first.actor(),
                                                first.sourceNodeRid(),
                                                first.sourceSessionRid(),
                                                first.requestId(),
                                                first.flags(),
                                                List.of(reply));
                            } finally {
                                received.forEach(
                                        systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendActorReceived
                                                ::close);
                            }
                            return CompletableFuture.completedFuture(null);
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = left.spotNode().createActor("actor-remote", create);
            }
            left.spotNode().rememberActorAuthority(actor, 89, 1, left.lifecycleGeneration());
            right.spotNode().rememberActorAuthority(actor, 89, 1, left.lifecycleGeneration());

            awaitAdmitted(right);

            CompletionStage<List<Message>> firstRequest;
            try (Message request = Message.from("remote-actor-request")) {
                firstRequest =
                        right.spotNode()
                                .requestToActor(
                                        actorRoute(left, actor),
                                        List.of(request),
                                        SendFlags.DONT_WAIT,
                                        Duration.ofSeconds(2),
                                        null);
            }
            try {
                List<systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived>
                        retained = firstDispatch.get(2, TimeUnit.SECONDS);
                assertEquals(1, retained.size());
                var first = retained.getFirst();
                awaitOutstandingApplicationLease(context, 0L);
                first.close();
                awaitOutstandingApplicationLease(context, 0L);
                try (Message response = Message.from("remote-actor-reply")) {
                    left.spotNode()
                            .replyActorNoBind(
                                    first.actor(),
                                    first.sourceNodeRid(),
                                    first.sourceSessionRid(),
                                    first.requestId(),
                                    first.flags(),
                                    List.of(response));
                }
            } finally {
                firstHandling.complete(null);
            }
            List<Message> reply = firstRequest.toCompletableFuture().get(2, TimeUnit.SECONDS);
            try {
                assertEquals("remote-actor-reply", reply.getFirst().toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
            ZLinkBackendActorRef staleAddress =
                    new ZLinkBackendActorRef(leftRid, actor.actorId(), actor.generation() + 1);
            right.spotNode()
                    .rememberActorAuthority(staleAddress, 89, 1, left.lifecycleGeneration());
            try (Message request = Message.from("remote-actor-progress")) {
                reply =
                        right.spotNode()
                                .requestToActor(
                                        actorRoute(left, staleAddress),
                                        List.of(request),
                                        SendFlags.DONT_WAIT,
                                        Duration.ofSeconds(2),
                                        null)
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS);
            }
            try {
                assertEquals("remote-actor-reply", reply.getFirst().toUtf8String());
            } finally {
                reply.forEach(Message::close);
            }
        }
    }

    @Test
    void logicalMulticastFansOutLocallyAndOncePerAdmittedRemoteNode() throws Exception {
        String endpoint = "inproc://jvm-m6b-multicast-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-multicast-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-multicast-right");
        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            left.setObjectRole(ZLinkMeshNodeObjectRole.SERVER);
            left.addChannel("events");
            left.setChannelWeight("events", 10_000);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-multicast-right-" + System.nanoTime());
            right.addChannel("events");
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);
            ZLinkBackendSpot remote = left.spotNode().createSpot("jvm-m6b-multicast-target");
            remote.setSubscription("events", "orders");

            awaitAdmitted(right, leftRid);
            assertEquals(leftRid, awaitPlacementTarget(right));

            var source = (ZLinkJavaRawSpot) right.spotNode().createSpot("jvm-m6b-multicast-source");
            var metadata = ZLinkApplicationMetadata.copyOf(Map.of("trace", "7")).frame();
            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("multicast")) {
                right.publishLogicalMulticast(
                        source, "events", "orders", metadata, List.of(packet, payload));
            }

            ZLinkBackendTopicMessage received = null;
            long receiveDeadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (received == null && System.nanoTime() < receiveDeadline) {
                received = remote.subscribe(ZLinkBackendRecvMode.DONT_WAIT);
                if (received == null) {
                    Thread.sleep(1);
                }
            }
            assertNotNull(received);
            try {
                assertEquals("events", received.channelName());
                assertEquals("orders", received.topic());
                assertEquals("multicast", received.parts().getLast().toUtf8String());
                assertEquals(metadataFrame("trace", "7"), received.applicationMetadata());
            } finally {
                received.parts().forEach(Message::close);
            }

            left.setPlacementWeight(0);
            long placementUpdateDeadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            Optional<RoutingId> placement;
            do {
                placement = right.selectPlacementTarget();
                if (placement.isPresent()) {
                    Thread.sleep(1);
                }
            } while (placement.isPresent() && System.nanoTime() < placementUpdateDeadline);
            assertTrue(placement.isEmpty());
        }
    }

    @Test
    void remoteLogicalMulticastPostsEachChildWithItsOwnReceivePermit() throws Exception {
        assertRemoteMulticastPermits(3, node -> {});
    }

    @Test
    void remoteLogicalMulticastAcceptsAdmittedSourceWithZeroWeight() throws Exception {
        assertRemoteMulticastPermits(3, node -> node.setChannelWeight("events", 0));
    }

    @Test
    void remoteLogicalMulticastAcceptsAdmittedSourceBeforeDescriptorUpdate() throws Exception {
        assertRemoteMulticastPermits(3, ZLinkJavaRawMeshNode::deferServiceReadyPublication);
    }

    @Test
    void remoteLogicalMulticastResumesPastBatchWithoutAnotherRecord() throws Exception {
        assertRemoteMulticastPermits(ZLinkJavaRawMeshNode.ingressBatchLimit() + 1, node -> {});
    }

    private static void assertRemoteMulticastPermits(
            int childCount, java.util.function.Consumer<ZLinkJavaRawMeshNode> configureSource)
            throws Exception {
        // Spec 04 application job queue §3: every child of a 1:N record has its own permit and is
        // counted, and only the record itself waits. The first child reaches the job memory limit
        // here, so the other children are posted past it and the next record waits as the source's
        // single waiter. The job count stays below PAUSED, which would stop the source's publish.
        String endpoint = "inproc://jvm-m6b-multicast-permit-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-multicast-permit-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-multicast-permit-right");
        var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(2L * childCount),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        80,
                        60,
                        4096L);
        LinkedBlockingQueue<ZLinkApplicationJobContext.QueuedOwnership> children =
                new LinkedBlockingQueue<>();
        AtomicInteger childrenWithoutPermit = new AtomicInteger();
        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            left.setApplicationJobQueue(queue);
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            left.setObjectRole(ZLinkMeshNodeObjectRole.SERVER);
            left.addChannel("events");
            left.setChannelWeight("events", 10_000);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-multicast-permit-right-" + System.nanoTime());
            right.addChannel("events");
            configureSource.accept(right);
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);
            for (int index = 0; index < childCount; index++) {
                ZLinkBackendSpot target =
                        left.spotNode().createSpot("jvm-m6b-multicast-permit-target-" + index);
                target.setSubscription("events", "orders");
                target.onDispatchEvent(
                        new ZLinkInternalAsyncSpotDispatchHandler() {
                            @Override
                            public CompletionStage<Void> handleAsync(
                                    ZLinkBackendSpotDispatchInfo info) {
                                return CompletableFuture.completedFuture(null);
                            }

                            @Override
                            public Boolean handleTopic(ZLinkBackendTopicMessage message) {
                                message.parts().forEach(Message::close);
                                // A child job takes the permit its poster holds for it.
                                var ownership = ZLinkApplicationJobContext.transferToQueuedJob();
                                if (ownership == null) {
                                    childrenWithoutPermit.incrementAndGet();
                                } else {
                                    children.add(ownership);
                                }
                                return true;
                            }
                        });
            }

            awaitAdmitted(right, leftRid);
            assertEquals(leftRid, awaitPlacementTarget(right));

            var source = (ZLinkJavaRawSpot) right.spotNode().createSpot("jvm-m6b-permit-source");
            publishMulticast(right, source);
            var held = takeMulticastChildren(children, childCount);
            assertEquals(childCount, queue.snapshot().queuedApplicationJobs());

            publishMulticast(right, source);
            awaitCapacityWaiters(queue, 1);
            assertNull(children.poll(), "the next record was received past the job memory limit");
            for (int child = 0; child < childCount; child++) {
                assertEquals(0, childrenWithoutPermit.get(), "a child was posted without a permit");
                assertTrue(queue.snapshot().capacityWaiters() <= 1, "more than one source waiter");
                assertNull(children.poll(), "the next record did not wait for every child");
                assertEquals(childCount - child, queue.snapshot().queuedApplicationJobs());
                // Handler entry returns the child's permit.
                held.get(child).close();
            }
            // The last return wakes the source without another record.
            takeMulticastChildren(children, childCount)
                    .forEach(ZLinkApplicationJobContext.QueuedOwnership::close);
            assertEquals(0, queue.snapshot().queuedApplicationJobs());
            assertEquals(0, childrenWithoutPermit.get(), "a child was posted without a permit");
        } finally {
            queue.close();
        }
    }

    private static void publishMulticast(ZLinkJavaRawMeshNode node, ZLinkJavaRawSpot source) {
        try (Message packet = Message.from("Packet");
                Message payload = Message.from("multicast")) {
            node.publishLogicalMulticast(
                    source,
                    "events",
                    "orders",
                    MetadataFrame.getDefaultInstance(),
                    List.of(packet, payload));
        }
    }

    private static List<ZLinkApplicationJobContext.QueuedOwnership> takeMulticastChildren(
            LinkedBlockingQueue<ZLinkApplicationJobContext.QueuedOwnership> children, int count)
            throws InterruptedException {
        var taken = new ArrayList<ZLinkApplicationJobContext.QueuedOwnership>();
        for (int child = 0; child < count; child++) {
            var ownership = children.poll(MULTICAST_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
            assertNotNull(ownership, "child " + child + " was not posted with a permit");
            taken.add(ownership);
        }
        return taken;
    }

    private static void awaitCapacityWaiters(ZLinkApplicationJobQueue queue, long expected) {
        long deadline = System.nanoTime() + MULTICAST_TIMEOUT.toNanos();
        while (queue.snapshot().capacityWaiters() != expected) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(
                        "capacity waiters "
                                + queue.snapshot().capacityWaiters()
                                + ", expected "
                                + expected);
            }
            Thread.onSpinWait();
        }
    }

    @Test
    void command39ActivatesOnlyTheRegisteredExactAuthorityFence() throws Exception {
        String endpoint = "inproc://jvm-m6b-instance-wire-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6b-instance-wire-left");
        RoutingId rightRid = RoutingId.from("jvm-m6b-instance-wire-right");
        String spotId = "jvm-m6b-instance-wire-spot";
        try (var context = Zlink.createContext();
                var left = new ZLinkJavaRawMeshNode(context, "mesh");
                var right = new ZLinkJavaRawMeshNode(context, "mesh")) {
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6b-instance-wire-right-" + System.nanoTime());
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);

            awaitAdmitted(right, leftRid);

            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) left.spotNode();
            target.registerInstanceSpotType("orders");
            var route =
                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                            leftRid,
                            left.lifecycleGeneration(),
                            spotId,
                            41,
                            "owner-a",
                            17,
                            9,
                            "store-3");
            target.registerInstanceSpotAuthority("orders", route);

            var metadata = ZLinkApplicationMetadata.copyOf(Map.of("trace", "3")).frame();
            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("activate")) {
                right.sendInstanceSpot(route, "orders", null, metadata, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }

            ZLinkBackendSpot activated = null;
            long activationDeadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (activated == null && System.nanoTime() < activationDeadline) {
                activated = target.localSpot(spotId);
                if (activated == null) {
                    Thread.sleep(1);
                }
            }
            assertNotNull(activated);
            assertEquals(41, activated.lifecycleGeneration());
            var routeDeadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            var received = activated.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
            while (received == null && System.nanoTime() < routeDeadline) {
                Thread.sleep(1);
                received = activated.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
            }
            assertNotNull(received);
            var delivered = received;
            try (delivered) {
                assertEquals("activate", delivered.parts().getLast().toUtf8String());
                assertEquals(metadataFrame("trace", "3"), delivered.applicationMetadata());
            }

            var stale =
                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                            leftRid,
                            route.targetNodeGeneration(),
                            spotId,
                            route.objectGeneration() - 1,
                            route.ownerId(),
                            route.authorityOwnerGeneration() - 1,
                            route.leaseGeneration() - 1,
                            "store-2");
            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("stale")) {
                right.sendInstanceSpot(
                                stale,
                                "orders",
                                null,
                                MetadataFrame.getDefaultInstance(),
                                List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            var staleDeadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            var reused = activated.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
            while (reused == null && System.nanoTime() < staleDeadline) {
                Thread.sleep(1);
                reused = activated.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
            }
            assertNotNull(reused);
            try (var reusedDelivery = reused) {
                assertEquals("stale", reusedDelivery.parts().getLast().toUtf8String());
            }
            assertEquals(41, activated.lifecycleGeneration());
        }
    }

    @Test
    void streamBindingDispatchesThroughFrameworkActorAuthority() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node)) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-stream-node");
            RoutingId sessionRid = RoutingId.from("jvm-m6b-session");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-stream-node-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            CompletableFuture<RoutingId> delivered = new CompletableFuture<>();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            return;
                        }
                        var received = info.actorMessages().getFirst();
                        delivered.complete(received.sourceSessionRid());
                        info.actorMessages()
                                .forEach(
                                        systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendActorReceived
                                                ::close);
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("actor-stream", create);
            }

            stream.startSessionService();
            long firstBindingGeneration = node.bindingGenerationSeed();
            stream.bindActor(sessionRid, actor, 1, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            assertFalse(
                    ((ZLinkJavaRawSpotNode) node.spotNode()).hasLocalActorBoundSessionRoute(actor));
            stream.publishBoundActor(sessionRid, actor.actorId());
            assertTrue(
                    ((ZLinkJavaRawSpotNode) node.spotNode()).hasLocalActorBoundSessionRoute(actor));
            try (Message message = Message.from("stream-ingress")) {
                assertTrue(
                        stream.sendBoundActor(
                                sessionRid,
                                actor.actorId(),
                                List.of(message),
                                SendFlags.DONT_WAIT));
            }
            assertEquals(sessionRid, delivered.get(1, TimeUnit.SECONDS));

            stream.bindActor(sessionRid, actor, 2, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            stream.publishBoundActor(sessionRid, actor.actorId());
            try (Message stale = Message.from("stale-local-ingress")) {
                assertFalse(
                        ((ZLinkJavaRawSpotNode) node.spotNode())
                                .forwardBoundStreamSession(
                                        actor,
                                        sessionRid,
                                        firstBindingGeneration,
                                        2,
                                        stream,
                                        List.of(stale)));
            }
            try (Message current = Message.from("current-local-ingress")) {
                assertTrue(
                        stream.sendBoundActor(
                                sessionRid,
                                actor.actorId(),
                                List.of(current),
                                SendFlags.DONT_WAIT));
            }

            stream.unbindActor(sessionRid, actor.actorId())
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            stream.sendBoundActor(
                                    sessionRid, actor.actorId(), List.of(), SendFlags.DONT_WAIT));
        }
    }

    @Test
    void remoteUnbindIsIdempotentAfterActorIsNoLongerCurrent() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-unbind-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-unbind-source");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-unbind-" + System.nanoTime());
            node.start();

            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            var actor =
                    new systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef(
                            nodeRid, "retired-actor", 1);
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            var inactive =
                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                            1, route, RoutingId.from("jvm-m6b-unbind-session"), false, 3);

            assertTrue(acceptRemoteStreamBinding(target, sourceRid, 7, inactive));
            assertTrue(acceptRemoteStreamBinding(target, sourceRid, 7, inactive));
            assertFalse(
                    acceptRemoteStreamBinding(
                            target,
                            sourceRid,
                            7,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    2, route, inactive.sessionRid(), true, 3)));
        }
    }

    @Test
    void remoteUnbindPushSnapshotWaitsForTheBindingOwnerTurn() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("unbind-snapshot-owner");
            RoutingId sourceRid = RoutingId.from("unbind-snapshot-source");
            RoutingId sessionRid = RoutingId.from("unbind-snapshot-session");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://unbind-snapshot-" + System.nanoTime());
            node.start();
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("unbind-snapshot-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            sourceRid,
                            7,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1, route, sessionRid, true, 3)));
            CompletableFuture<CompletionStage<Void>> submitted = new CompletableFuture<>();
            try (Message late = Message.from("late")) {
                assertTrue(
                        target.applyRemoteStreamBinding(
                                        sourceRid,
                                        7,
                                        sourceRid.toString(),
                                        1,
                                        new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                                2, route, sessionRid, false, 3),
                                        accepted -> {
                                            assertEquals(0, accepted.terminalResult());
                                            Thread.ofVirtual()
                                                    .start(
                                                            () ->
                                                                    submitted.complete(
                                                                            target
                                                                                    .sendRemoteActorBoundSession(
                                                                                            actor,
                                                                                            List.of(
                                                                                                    late))));
                                            assertDoesNotThrow(
                                                    () -> submitted.get(1, TimeUnit.SECONDS));
                                        })
                                .toCompletableFuture()
                                .get(1, TimeUnit.SECONDS));
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        submitted
                                                .get(1, TimeUnit.SECONDS)
                                                .toCompletableFuture()
                                                .get(1, TimeUnit.SECONDS));
                assertEquals(
                        SubmitResult.NOT_FOUND,
                        ((ZlinkSubmitException) failure.getCause()).getResult());
            }
        }
    }

    @Test
    void remoteBindingRouteIsInstalledBeforeCommandReplySubmission() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-linearized-node");
            RoutingId sourceRid = RoutingId.from("jvm-m6b-linearized-source");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-linearized-" + System.nanoTime());
            node.start();

            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("linearized-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            var actorBinding =
                    new java.util.concurrent.atomic.AtomicReference<
                            ZLinkInternalSpotNode.BoundSessionRoute>();
            target.setRemoteSessionBindingOwner(
                    (spotNode, ref, transition) ->
                            CompletableFuture.completedFuture(
                                            transition.apply(
                                                    new ZLinkInternalSpotNode
                                                            .RemoteSessionBindingTransition() {
                                                        @Override
                                                        public void bind(
                                                                ZLinkInternalSpotNode
                                                                                .BoundSessionRoute
                                                                        bound) {
                                                            actorBinding.set(bound);
                                                        }

                                                        @Override
                                                        public void retire(
                                                                ZLinkInternalSpotNode
                                                                                .BoundSessionRoute
                                                                        retired) {
                                                            actorBinding.set(null);
                                                        }
                                                    }))
                                    .thenCompose(stage -> stage));
            var command =
                    new ZLinkServiceM6BWireCodec.BoundSessionBind(
                            1, route, RoutingId.from("jvm-m6b-linearized-session"), true, 3);

            assertTrue(
                    target.applyRemoteStreamBinding(
                                    sourceRid,
                                    7,
                                    sourceRid.toString(),
                                    1,
                                    command,
                                    accepted -> {
                                        assertEquals(0, accepted.terminalResult());
                                        assertEquals(
                                                command.bindingGeneration(),
                                                actorBinding.get().bindingGeneration());
                                        assertTrue(target.hasRemoteActorBoundSessionRoute(actor));
                                        assertEquals(
                                                command.bindingGeneration(),
                                                target.boundSessionRoute(actor)
                                                        .orElseThrow()
                                                        .bindingGeneration());
                                    })
                            .toCompletableFuture()
                            .join());
            assertTrue(target.hasRemoteActorBoundSessionRoute(actor));
        }
    }

    @Test
    void relocatedActorCanPushToItsLocalSessionBeforeRouteUpdate() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-colocated-owner");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-colocated-" + System.nanoTime());
            node.start();

            var target = node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("colocated-actor", create);
            }
            long generation = node.lifecycleGeneration();
            var route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, generation, 41, 7);
            var session =
                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                            nodeRid,
                            generation,
                            nodeRid.toString(),
                            7,
                            RoutingId.from("jvm-m6b-colocated-session"),
                            5);
            target.installRelocatingActorBoundSession(
                            route, session, new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            try (Message push = Message.from("join completed")) {
                byte[] expectedPayload =
                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(push)).payload();
                var deliveries = new AtomicInteger();
                node.setBoundSessionSendHandler(
                        (source, sourceGeneration, command, payload, traceDrops) -> {
                            assertEquals(nodeRid, source);
                            assertEquals(generation, sourceGeneration);
                            assertEquals(
                                    new ZLinkServiceM6BWireCodec.BoundSessionSend(route, 5),
                                    command);
                            assertArrayEquals(expectedPayload, payload.payload());
                            deliveries.incrementAndGet();
                            return CompletableFuture.completedFuture(true);
                        });

                target.sendRemoteActorBoundSession(actor, List.of(push))
                        .toCompletableFuture()
                        .join();
                assertEquals(1, deliveries.get());

                // The local Session owner refusing a stale binding ends Unavailable.
                node.setBoundSessionSendHandler(
                        (source, sourceGeneration, command, payload, traceDrops) ->
                                CompletableFuture.completedFuture(false));
                var refused =
                        assertThrows(
                                java.util.concurrent.CompletionException.class,
                                () ->
                                        target.sendRemoteActorBoundSession(actor, List.of(push))
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        SubmitResult.NOT_CONNECTED,
                        ((ZlinkSubmitException) refused.getCause()).getResult());
            }
        }
    }

    @RepeatedTest(20)
    void transferredReplyToRelocatedActorUsesLocalSessionReplyPath() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-transferred-reply-owner");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-transferred-reply-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);

            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("transferred-reply-actor", create);
            }
            long lifecycle = node.lifecycleGeneration();
            var localOwner = ZLinkTestSessionOwners.token(nodeRid, lifecycle);
            var route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, lifecycle, 41, 7);
            var sessionRid = RoutingId.from("jvm-m6b-transferred-reply-session");
            target.installRelocatingActorBoundSession(
                            route,
                            new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                    nodeRid,
                                    lifecycle,
                                    localOwner.ownerId(),
                                    localOwner.ownerLeaseGeneration(),
                                    sessionRid,
                                    5),
                            new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            UUID operation = UUID.randomUUID();
            var caller =
                    new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(
                            operation, 5, 3);
            ZLinkCompletionBridge.await(
                    node.operationRegistry()
                            .<List<Message>>submitTerminal(
                                    operation,
                                    Duration.ofMinutes(1),
                                    ignored -> null,
                                    frames -> frames.forEach(Message::close),
                                    caller));
            var order = new CopyOnWriteArrayList<String>();
            var pushCount = new AtomicInteger();
            caller.thenAccept(
                    frames -> {
                        try {
                            assertArrayEquals(
                                    "reply".getBytes(StandardCharsets.UTF_8),
                                    frames.getFirst().toByteArray());
                            order.add("reply");
                        } finally {
                            frames.forEach(Message::close);
                        }
                    });
            node.setBoundSessionSendHandler(
                    (source, sourceGeneration, command, payload, traceDrops) -> {
                        order.add(
                                pushCount.getAndIncrement() == 0
                                        ? "push-before-reply"
                                        : "push-after-reply");
                        return CompletableFuture.completedFuture(true);
                    });
            var tail = new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 5, 3);
            Throwable replyFailure = null;
            try (Message before = Message.from("before");
                    Message reply = Message.from("reply");
                    Message after = Message.from("after")) {
                target.sendRemoteActorBoundSession(actor, List.of(before))
                        .toCompletableFuture()
                        .join();
                try {
                    target.submitTransferredBoundSessionReply(
                                    actor,
                                    operation.getMostSignificantBits(),
                                    operation.getLeastSignificantBits(),
                                    tail,
                                    List.of(reply))
                            .toCompletableFuture()
                            .join();
                } catch (java.util.concurrent.CompletionException failure) {
                    replyFailure = failure.getCause();
                }
                target.sendRemoteActorBoundSession(actor, List.of(after))
                        .toCompletableFuture()
                        .join();
            }

            assertEquals(List.of("push-before-reply", "reply", "push-after-reply"), order);
            assertNull(replyFailure);
            assertEquals(0, node.operationRegistry().pendingCount());

            UUID forwardedOperation = UUID.randomUUID();
            var forwardedCaller =
                    new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(
                            forwardedOperation, 5, 4);
            ZLinkCompletionBridge.await(
                    node.operationRegistry()
                            .<List<Message>>submitTerminal(
                                    forwardedOperation,
                                    Duration.ofMinutes(1),
                                    ignored -> null,
                                    frames -> frames.forEach(Message::close),
                                    forwardedCaller));
            var forwardedRequest =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            true,
                            null,
                            forwardedOperation.getMostSignificantBits(),
                            forwardedOperation.getLeastSignificantBits(),
                            0,
                            new ZLinkServiceM6BWireCodec.ActorIdentity(
                                    actor.actorId(), actor.generation()),
                            route,
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 5, 4));
            var forwardedBinding = target.remoteReplyBinding(forwardedRequest);
            assertNotNull(forwardedBinding);
            var receiptCount = new AtomicInteger();
            var forwardedDone = new CompletableFuture<Void>();
            try (Message reply = Message.from("forwarded reply")) {
                target.stateLane
                        .runAsync(
                                () -> {
                                    node.submitBoundTerminal(
                                            forwardedBinding,
                                            forwardedRequest,
                                            List.of(reply),
                                            null,
                                            () -> {
                                                receiptCount.incrementAndGet();
                                                forwardedDone.complete(null);
                                            },
                                            forwardedDone::completeExceptionally);
                                })
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                forwardedDone.get(2, TimeUnit.SECONDS);
            }
            assertTrue(forwardedCaller.isDone());
            assertEquals(1, receiptCount.get());
            assertEquals(0, node.operationRegistry().pendingCount());
        }
    }

    @RepeatedTest(20)
    void localBindingLanePlacesPushBeforeCloseAndSealWithoutWaitingForStreamCompletion()
            throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var nodeRid = RoutingId.from("jvm-m6b-local-lane-owner");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-local-lane-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("local-lane-actor", create);
            }
            long lifecycle = node.lifecycleGeneration();
            var localOwner = ZLinkTestSessionOwners.token(nodeRid, lifecycle);
            var sessionRid = RoutingId.from("jvm-m6b-local-lane-session");
            var route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, lifecycle, 41, 7);
            var session =
                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                            nodeRid,
                            lifecycle,
                            localOwner.ownerId(),
                            localOwner.ownerLeaseGeneration(),
                            sessionRid,
                            5);
            target.installRelocatingActorBoundSession(
                            route, session, new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            var events = new CopyOnWriteArrayList<String>();
            var pushIndex = new AtomicInteger();
            var firstPushCompletion = new CompletableFuture<Boolean>();
            var secondPushCompletion = new CompletableFuture<Boolean>();
            var closeCompletion = new CompletableFuture<Void>();
            node.setBoundSessionSendHandler(
                    (source, sourceGeneration, command, payload, traceDrops) -> {
                        events.add("push-" + pushIndex.getAndIncrement());
                        return events.size() == 1 ? firstPushCompletion : secondPushCompletion;
                    });
            node.setBoundSessionCloseHandler(
                    (request, pending) -> {
                        events.add("close");
                        return closeCompletion;
                    });
            try (Message first = Message.from("first");
                    Message second = Message.from("second")) {
                node.sendBoundSession(
                        localSessionBinding(actor, nodeRid, lifecycle, localOwner, sessionRid),
                        List.of(first),
                        -1);
                var close =
                        node.requestBoundSessionClose(
                                new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                        1,
                                        actor.actorId(),
                                        actor.generation(),
                                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                                nodeRid,
                                                lifecycle,
                                                localOwner.ownerId(),
                                                localOwner.ownerLeaseGeneration(),
                                                sessionRid,
                                                5)),
                                Duration.ofSeconds(5));
                assertEquals(List.of("push-0", "close"), events);
                firstPushCompletion.complete(true);
                closeCompletion.complete(null);
                close.toCompletableFuture().join();

                node.setSessionRelocationSealHandler(
                        (receiver, source, command) -> {
                            events.add("seal");
                            return CompletableFuture.completedFuture(
                                    new ZLinkServiceM6BWireCodec.SessionRelocationSealed(
                                            command.relocation(),
                                            command.coordinator(),
                                            command.actor(),
                                            command.session(),
                                            zlink.framework.service.v1.ServiceWireV1
                                                    .SessionSealResult.SESSION_SEAL_RESULT_SEALED));
                        });
                node.sendBoundSession(
                        localSessionBinding(actor, nodeRid, lifecycle, localOwner, sessionRid),
                        List.of(second),
                        -1);
                var seal =
                        new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                                new ZLinkServiceM6BWireCodec.RelocationIdentity(3, 4),
                                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                        localOwner.ownerId(),
                                        localOwner.ownerLeaseGeneration(),
                                        nodeRid,
                                        lifecycle,
                                        "store-v5"),
                                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                                route,
                                session,
                                RoutingId.from("jvm-m6b-local-lane-target"),
                                2);
                node.sealSessionRelocation(nodeRid, seal, Duration.ofSeconds(5))
                        .toCompletableFuture()
                        .join();
                assertEquals(List.of("push-0", "close", "push-1", "seal"), events);
                secondPushCompletion.complete(true);
            }
        }
    }

    @RepeatedTest(20)
    void localStoredReplyReservationWaitsForStateLaneBeforeLaterPushAndClose() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var nodeRid = RoutingId.from("jvm-m6b-local-replay-owner");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-local-replay-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("local-replay-actor", create);
            }
            long lifecycle = node.lifecycleGeneration();
            var localOwner = ZLinkTestSessionOwners.token(nodeRid, lifecycle);
            var sessionRid = RoutingId.from("jvm-m6b-local-replay-session");
            var route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, lifecycle, 41, 7);
            target.installRelocatingActorBoundSession(
                            route,
                            new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                    nodeRid,
                                    lifecycle,
                                    localOwner.ownerId(),
                                    localOwner.ownerLeaseGeneration(),
                                    sessionRid,
                                    5),
                            new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            var reservation = node.reserveSessionReply(nodeRid, sessionRid, 5);
            var events = new CopyOnWriteArrayList<String>();
            var acceptedBySession = new CompletableFuture<Void>();
            var acceptedSubmission = new AtomicReference<CompletableFuture<Void>>();
            var acceptedAtPush = new AtomicBoolean();
            node.setBoundSessionSendHandler(
                    (source, sourceGeneration, command, payload, traceDrops) -> {
                        var accepted = acceptedSubmission.get();
                        acceptedAtPush.set(accepted != null && accepted.isDone());
                        events.add("36 push");
                        return CompletableFuture.completedFuture(true);
                    });
            node.setBoundSessionCloseHandler(
                    (request, pending) -> {
                        events.add("54 close");
                        return CompletableFuture.completedFuture(null);
                    });
            node.setSessionRelocationSealHandler(
                    (receiver, source, command) -> {
                        events.add("42 seal");
                        return CompletableFuture.completedFuture(
                                new ZLinkServiceM6BWireCodec.SessionRelocationSealed(
                                        command.relocation(),
                                        command.coordinator(),
                                        command.actor(),
                                        command.session(),
                                        zlink.framework.service.v1.ServiceWireV1.SessionSealResult
                                                .SESSION_SEAL_RESULT_SEALED));
                    });
            var laneStarted = new CompletableFuture<Void>();
            var releaseLane = new CompletableFuture<Void>();
            var laneTurn =
                    target.stateLane.runAsync(
                            () -> {
                                laneStarted.complete(null);
                                releaseLane.join();
                            });
            laneStarted.get(2, TimeUnit.SECONDS);
            try (Message push = Message.from("after replay")) {
                var expectedSource =
                        new ZLinkServiceRelocationWireCodec.RequestSourceFence(
                                localOwner.ownerId(),
                                localOwner.ownerLeaseGeneration(),
                                nodeRid,
                                lifecycle);
                var relay =
                        new ZLinkServiceRelocationWireCodec.ReplyRelay(
                                new ZLinkServiceRelocationWireCodec.Operation(7, 9),
                                1,
                                new ZLinkServiceRelocationWireCodec.RelocationId(2, 3),
                                1,
                                new ZLinkServiceRelocationWireCodec.CoordinatorFence(
                                        localOwner.ownerId(),
                                        localOwner.ownerLeaseGeneration(),
                                        nodeRid,
                                        lifecycle,
                                        "store-v5"),
                                4,
                                1,
                                RequestResult.OK.value(),
                                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
                var stored = new ZLinkServiceRelocationWireCodec.StoredReply(relay, null, null);
                var delivery =
                        ZLinkBindingSubmissions.submitRelay(
                                reservation,
                                (accepted, current) -> {
                                    acceptedSubmission.set(accepted);
                                    accepted.whenComplete(
                                            (ignored, failure) -> {
                                                if (failure == null) {
                                                    events.add("33 accepted by Session");
                                                    acceptedBySession.complete(null);
                                                }
                                            });
                                    return node.requestRelocationReplyRelay(
                                            nodeRid,
                                            expectedSource,
                                            stored,
                                            Duration.ofSeconds(1),
                                            accepted,
                                            current);
                                });
                node.sendBoundSession(
                        localSessionBinding(actor, nodeRid, lifecycle, localOwner, sessionRid),
                        List.of(push),
                        -1);
                var close =
                        node.requestBoundSessionClose(
                                new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                        1,
                                        actor.actorId(),
                                        actor.generation(),
                                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                                nodeRid,
                                                lifecycle,
                                                localOwner.ownerId(),
                                                localOwner.ownerLeaseGeneration(),
                                                sessionRid,
                                                5)),
                                Duration.ofSeconds(2));
                assertEquals(List.of(), events);
                assertFalse(delivery.toCompletableFuture().isDone());
                releaseLane.complete(null);
                laneTurn.toCompletableFuture().get(2, TimeUnit.SECONDS);
                delivery.toCompletableFuture().get(2, TimeUnit.SECONDS);
                close.toCompletableFuture().get(2, TimeUnit.SECONDS);
                acceptedBySession.get(2, TimeUnit.SECONDS);
            } finally {
                releaseLane.complete(null);
            }

            assertEquals(3, events.size());
            assertTrue(
                    acceptedAtPush.get(),
                    "command 33 must reach the Session state lane before command 36");
            assertTrue(
                    events.containsAll(List.of("33 accepted by Session", "36 push", "54 close")));
        }
    }

    @RepeatedTest(20)
    void expiredOrCancelledLocalSessionRequestReplyDoesNotHoldLaterPushOrClose() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            var nodeRid = RoutingId.from("jvm-m6b-expired-reply-owner");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-expired-reply-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("expired-reply-actor", create);
            }
            long lifecycle = node.lifecycleGeneration();
            var localOwner = ZLinkTestSessionOwners.token(nodeRid, lifecycle);
            var sessionRid = RoutingId.from("jvm-m6b-expired-reply-session");
            var route = new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, lifecycle, 41, 7);
            target.installRelocatingActorBoundSession(
                            route,
                            new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                    nodeRid,
                                    lifecycle,
                                    localOwner.ownerId(),
                                    localOwner.ownerLeaseGeneration(),
                                    sessionRid,
                                    5),
                            new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            UUID operation = UUID.randomUUID();
            var caller =
                    new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(
                            operation, 5, 3);
            ZLinkCompletionBridge.await(
                    node.operationRegistry()
                            .<List<Message>>submitTerminal(
                                    operation,
                                    Duration.ofMillis(20),
                                    ignored -> null,
                                    frames -> frames.forEach(Message::close),
                                    caller));
            assertThrows(ExecutionException.class, () -> caller.get(2, TimeUnit.SECONDS));

            UUID cancelledOperation = UUID.randomUUID();
            var cancelledCaller =
                    new ZLinkServiceOperationRegistry.OrderedSessionRequest<List<Message>>(
                            cancelledOperation, 5, 4);
            ZLinkCompletionBridge.await(
                    node.operationRegistry()
                            .<List<Message>>submitTerminal(
                                    cancelledOperation,
                                    Duration.ofMinutes(1),
                                    ignored -> null,
                                    frames -> frames.forEach(Message::close),
                                    cancelledCaller));
            assertTrue(cancelledCaller.cancel(false));

            var events = new CopyOnWriteArrayList<String>();
            node.setBoundSessionSendHandler(
                    (source, sourceGeneration, command, payload, traceDrops) -> {
                        events.add("push");
                        return CompletableFuture.completedFuture(true);
                    });
            node.setBoundSessionCloseHandler(
                    (request, pending) -> {
                        events.add("close");
                        return CompletableFuture.completedFuture(null);
                    });
            try (Message reply = Message.from("late reply");
                    Message push = Message.from("push")) {
                Throwable lateReplyFailure = null;
                try {
                    target.submitTransferredBoundSessionReply(
                                    actor,
                                    operation.getMostSignificantBits(),
                                    operation.getLeastSignificantBits(),
                                    new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 5, 3),
                                    List.of(reply))
                            .toCompletableFuture()
                            .join();
                } catch (java.util.concurrent.CompletionException failure) {
                    lateReplyFailure = failure.getCause();
                }
                Throwable cancelledReplyFailure = null;
                try {
                    target.submitTransferredBoundSessionReply(
                                    actor,
                                    cancelledOperation.getMostSignificantBits(),
                                    cancelledOperation.getLeastSignificantBits(),
                                    new ZLinkServiceM6BWireCodec.BoundSessionTail(sessionRid, 5, 4),
                                    List.of(reply))
                            .toCompletableFuture()
                            .join();
                } catch (java.util.concurrent.CompletionException failure) {
                    cancelledReplyFailure = failure.getCause();
                }
                node.sendBoundSession(
                                localSessionBinding(
                                        actor, nodeRid, lifecycle, localOwner, sessionRid),
                                List.of(push),
                                -1)
                        .toCompletableFuture()
                        .join();
                assertNull(lateReplyFailure);
                assertNull(cancelledReplyFailure);
            }
            node.requestBoundSessionClose(
                            new ZLinkServiceM6BWireCodec.BoundSessionClose(
                                    1,
                                    actor.actorId(),
                                    actor.generation(),
                                    new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                            nodeRid,
                                            lifecycle,
                                            localOwner.ownerId(),
                                            localOwner.ownerLeaseGeneration(),
                                            sessionRid,
                                            5)),
                            Duration.ofSeconds(2))
                    .toCompletableFuture()
                    .join();

            assertEquals(List.of("push", "close"), events);
            assertEquals(0, node.operationRegistry().pendingCount());
        }
    }

    @Test
    void command44TargetBindAcceptsPreinstalledFenceIdempotently() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-route-target");
            RoutingId sessionOwnerRid = RoutingId.from("jvm-m6b-route-session-owner");
            RoutingId sessionRid = RoutingId.from("jvm-m6b-route-session");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://jvm-m6b-route-" + System.nanoTime());
            node.start();

            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("route-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 7, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 7);
            var session =
                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                            sessionOwnerRid, 11, sessionOwnerRid.toString(), 1, sessionRid, 5);
            target.installRelocatingActorBoundSession(
                            route, session, new ZLinkBoundSessionSequence())
                    .toCompletableFuture()
                    .join();

            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            sessionOwnerRid,
                            11,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1, route, sessionRid, true, 5)));
            assertEquals(5, target.boundSessionRoute(actor).orElseThrow().bindingGeneration());

            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            sessionOwnerRid,
                            11,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    2, route, sessionRid, true, 6)));
            assertEquals(6, target.boundSessionRoute(actor).orElseThrow().bindingGeneration());
        }
    }

    @Test
    void remoteRouteChangesOnlyInTheRemoteBindingOwnerTurn() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId sessionOwnerRid = RoutingId.from("jvm-m6b-owner-turn-session-owner");
            RoutingId sessionRid = RoutingId.from("jvm-m6b-owner-turn-session");
            node.setRoutingId(RoutingId.from("jvm-m6b-owner-turn-target"));
            node.setBind("inproc://jvm-m6b-owner-turn-" + System.nanoTime());
            node.start();

            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("owner-turn-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 7, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 7);
            var session =
                    new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                            sessionOwnerRid, 11, sessionOwnerRid.toString(), 1, sessionRid, 5);
            ZLinkStateLane ownerTurn = new ZLinkStateLane();
            target.setRemoteSessionBindingOwner(
                    (spotNode, ref, transition) ->
                            ownerTurn
                                    .runAsync(
                                            () ->
                                                    transition.apply(
                                                            ZLinkInternalSpotNode
                                                                    .RemoteSessionBindingTransition
                                                                    .NONE))
                                    .thenCompose(stage -> stage));

            CompletableFuture<Void> release = new CompletableFuture<>();
            ownerTurn.runAsync(
                    () -> {
                        release.join();
                        return null;
                    });
            CompletionStage<Void> installed =
                    target.installRelocatingActorBoundSession(
                            route, session, new ZLinkBoundSessionSequence());
            assertFalse(target.hasRemoteActorBoundSessionRoute(actor));
            release.complete(null);
            installed.toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(5, target.boundSessionRoute(actor).orElseThrow().bindingGeneration());

            CompletableFuture<Void> retireRelease = new CompletableFuture<>();
            ownerTurn.runAsync(
                    () -> {
                        retireRelease.join();
                        return null;
                    });
            target.closeActorBoundSession(actor, Duration.ofSeconds(1));
            assertTrue(target.hasRemoteActorBoundSessionRoute(actor));
            retireRelease.complete(null);
            ownerTurn.runAsync(() -> null).toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertFalse(target.hasRemoteActorBoundSessionRoute(actor));
        }
    }

    @Test
    void laterLocalBindIsNotErasedByAnEarlierRemoteBind() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId sessionOwnerRid = RoutingId.from("jvm-m6b-two-owners-session-owner");
            RoutingId localSessionRid = RoutingId.from("jvm-m6b-two-owners-local-session");
            node.setRoutingId(RoutingId.from("jvm-m6b-two-owners-actor-node"));
            node.setBind("inproc://jvm-m6b-two-owners-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("two-owners-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            ZLinkStateLane ownerTurn = new ZLinkStateLane();
            target.setRemoteSessionBindingOwner(
                    (spotNode, ref, transition) ->
                            ownerTurn
                                    .runAsync(
                                            () ->
                                                    transition.apply(
                                                            ZLinkInternalSpotNode
                                                                    .RemoteSessionBindingTransition
                                                                    .NONE))
                                    .thenCompose(stage -> stage));
            CompletableFuture<Void> release = new CompletableFuture<>();
            ownerTurn.runAsync(
                    () -> {
                        release.join();
                        return null;
                    });
            // The remote bind is submitted first and the same-node bind second.
            CompletionStage<Boolean> remote =
                    target.applyRemoteStreamBinding(
                            sessionOwnerRid,
                            7,
                            sessionOwnerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1,
                                    route,
                                    RoutingId.from("jvm-m6b-two-owners-remote-session"),
                                    true,
                                    3),
                            accepted -> {});
            var local =
                    target.bindStreamSession(
                            localSessionRid, actor, 9, 1, null, Duration.ofSeconds(1));
            target.publishStreamSession(localSessionRid, actor, 9, 1, 1, null, 41);
            release.complete(null);
            assertTrue(remote.toCompletableFuture().get(5, TimeUnit.SECONDS));
            local.toCompletableFuture().get(5, TimeUnit.SECONDS);
            ownerTurn.runAsync(() -> null).toCompletableFuture().get(5, TimeUnit.SECONDS);

            assertTrue(
                    target.hasLocalActorBoundSessionRoute(actor),
                    "the later same-node bind was erased");
            assertFalse(
                    target.hasRemoteActorBoundSessionRoute(actor),
                    "the earlier remote bind stayed current");
        }
    }

    @Test
    void remoteBindingIdentityFencesOldOwnerEpochWithoutGlobalCounter() throws Exception {
        try (var context = Zlink.createContext();
                var actorNode = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId actorNodeRid = RoutingId.from("jvm-m6b-identity-actor-node");
            actorNode.setRoutingId(actorNodeRid);
            actorNode.setBind("inproc://jvm-m6b-identity-" + System.nanoTime());
            actorNode.start();
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) actorNode.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("actor-owner-epoch", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, actorNode.lifecycleGeneration(), 41, 1);
            RoutingId ownerA = RoutingId.from("session-owner-a");
            RoutingId ownerB = RoutingId.from("session-owner-b");
            RoutingId sessionA = RoutingId.from("session-a");
            RoutingId sessionB = RoutingId.from("session-b");

            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            ownerA,
                            90,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1, route, sessionA, true, 50)));
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            ownerB,
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    2, route, sessionB, true, 1)));
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            ownerA,
                            90,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    3, route, sessionA, false, 50)));
            assertBoundIngressRejected(target, ownerA, 90, route, sessionA, 50, 1);
            assertBoundIngressAccepted(target, ownerB, 1, route, sessionB, 1, 1);

            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            ownerB,
                            2,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    4, route, sessionB, true, 1)));
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            ownerB,
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    5, route, sessionB, false, 1)));
            assertBoundIngressRejected(target, ownerB, 1, route, sessionB, 1, 2);
            assertBoundIngressAccepted(target, ownerB, 2, route, sessionB, 1, 1);
        }
    }

    @Test
    void followedBoundActorSendUsesCurrentBindingInsteadOfIngressOwner() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("follow-target"));
            node.setBind("inproc://follow-target-" + System.nanoTime());
            node.start();
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("follow-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            var session = RoutingId.from("follow-session");
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            RoutingId.from("session-owner"),
                            11,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1, route, session, true, 7)));
            var relay =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            RoutingId.from("previous-actor-owner"), 23, "previous-owner", 1);
            var delivered = new CompletableFuture<String>();
            var deliveries = new AtomicInteger();
            target.entrySpot()
                    .onDispatchEvent(
                            info -> {
                                if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE)
                                    return;
                                try {
                                    deliveries.incrementAndGet();
                                    delivered.complete(
                                            new String(
                                                    info.actorMessages()
                                                            .getLast()
                                                            .message()
                                                            .toByteArray(),
                                                    StandardCharsets.UTF_8));
                                } finally {
                                    info.actorMessages().forEach(ZLinkBackendActorReceived::close);
                                }
                            });
            var current = new ZLinkServiceM6BWireCodec.BoundSessionTail(session, 7, 1);
            try (var direct = Message.from("direct from wrong owner")) {
                assertFalse(
                        target.enqueueRemoteActor(
                                relay,
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false, null, 0, 0, 0, null, route, current),
                                () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {1}),
                                List.of(direct),
                                null,
                                null,
                                null));
            }
            var failure = new CompletableFuture<Throwable>();
            var follow =
                    new ZLinkServiceM6BWireCodec.ActorMessage(
                            false, null, 0, 0, 1, null, route, current);
            try (var payload = Message.from("followed payload")) {
                assertTrue(
                        target.enqueueRemoteActor(
                                relay,
                                follow,
                                () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {2}),
                                List.of(payload),
                                null,
                                null,
                                failure::complete));
                assertEquals("followed payload", delivered.get(1, TimeUnit.SECONDS));
            }
            assertFalse(failure.isDone());

            var mismatches =
                    List.of(
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(session, 8, 2),
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                    RoutingId.from("old-session"), 7, 2));
            for (var mismatch : mismatches) {
                var rejected = new CompletableFuture<Throwable>();
                try (var payload = Message.from("stale binding")) {
                    assertTrue(
                            target.enqueueRemoteActor(
                                    relay,
                                    new ZLinkServiceM6BWireCodec.ActorMessage(
                                            false, null, 0, 0, 1, null, route, mismatch),
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {3}),
                                    List.of(payload),
                                    null,
                                    null,
                                    rejected::complete));
                }
                var unavailable =
                        assertInstanceOf(ZLinkFrameworkException.class, rejected.getNow(null));
                assertEquals(ZLinkFrameworkErrorKind.UNAVAILABLE, unavailable.kind());
                int[] terminal = ZLinkJavaRawMeshNode.relayedFailurePair(unavailable);
                var reply =
                        ZLinkServiceM6AWireCodec.parseRecord(
                                        ByteBuffer.wrap(
                                                ZLinkServiceM6AWireCodec.encodeGenericReply(
                                                        1, terminal[0], terminal[1])))
                                .getReply();
                assertEquals(
                        zlink.framework.service.v1.ServiceWireV1.RequestTerminalResult
                                .REQUEST_TERMINAL_RESULT_CONFLICT,
                        reply.getTerminalResult());
                assertEquals(
                        zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode
                                .FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE,
                        reply.getFailureCode());
            }
            assertEquals(1, deliveries.get());
        }
    }

    @Test
    void messageFromTheOriginOfTheMoveIsCheckedAndQueuedAtTheCurrentGeneration() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("moved-target"));
            node.setBind("inproc://moved-target-" + System.nanoTime());
            node.start();
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("moved-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var session = RoutingId.from("moved-session");
            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            RoutingId.from("session-owner"),
                            11,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1,
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            actor, node.lifecycleGeneration(), 41, 1),
                                    session,
                                    true,
                                    7)));
            var origin =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            RoutingId.from("origin"), 23, "origin-owner", 1);
            var other =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            RoutingId.from("other"), 23, "other-owner", 1);
            target.setRelocationStagingIngressHandler(new MovedHere(origin));
            var queued = new CopyOnWriteArrayList<Long>();
            target.entrySpot()
                    .onDispatchEvent(
                            info -> {
                                if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE)
                                    return;
                                for (var message : info.actorMessages()) {
                                    queued.add(
                                            message.acceptedJournalRecord()
                                                    .header()
                                                    .getBody()
                                                    .getCase10()
                                                    .getTargetActor()
                                                    .getExpectedAuthorityOwnerGeneration());
                                    message.close();
                                }
                            });
            var current = new ZLinkServiceM6BWireCodec.BoundSessionTail(session, 7, 1);

            assertFalse(offerMovedRequest(target, other, actor, 40, current, null));
            assertFalse(offerMovedRequest(target, origin, actor, 39, current, null));
            var stale = new CompletableFuture<Throwable>();
            assertTrue(
                    offerMovedRequest(
                            target,
                            origin,
                            actor,
                            40,
                            new ZLinkServiceM6BWireCodec.BoundSessionTail(session, 6, 1),
                            stale::complete));
            assertEquals(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    assertInstanceOf(ZLinkFrameworkException.class, stale.getNow(null)).kind());
            assertEquals(List.of(), queued);

            assertTrue(offerMovedRequest(target, origin, actor, 40, current, null));
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (queued.isEmpty() && System.nanoTime() < deadline) Thread.sleep(1);
            assertEquals(List.of(41L), queued);
            var repeated = new CompletableFuture<Throwable>();
            assertTrue(offerMovedRequest(target, origin, actor, 40, current, repeated::complete));
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, repeated.getNow(null)).kind());
            assertEquals(List.of(41L), queued);
        }
    }

    @Test
    void spotMessageFromTheOriginOfTheMoveIsQueuedAtTheCurrentGeneration() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("moved-spot-target"));
            node.setBind("inproc://moved-spot-target-" + System.nanoTime());
            node.start();
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            var spot = target.createSpot("moved-spot");
            spot.rememberSpotAuthority(
                    node.routingId(), "moved-spot", spot.lifecycleGeneration(), 41, 1);
            var origin =
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            RoutingId.from("origin"), 23, "origin-owner", 1);
            target.setRelocationStagingIngressHandler(new MovedHere(origin));
            var queued = new CompletableFuture<Long>();
            spot.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) return;
                        try (var received = spot.recvRoute(ZLinkBackendRecvMode.DONT_WAIT)) {
                            queued.complete(
                                    received.acceptedJournalRecord()
                                            .header()
                                            .getBody()
                                            .getCase5()
                                            .getTargetSpot()
                                            .getExpectedAuthorityOwnerGeneration());
                        }
                    });
            var header =
                    new ZLinkServiceM6BWireCodec.SpotMessage(
                            false,
                            null,
                            1,
                            1,
                            1,
                            "source-spot",
                            new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                    "moved-spot",
                                    spot.lifecycleGeneration(),
                                    node.routingId(),
                                    node.lifecycleGeneration(),
                                    40,
                                    1));
            var payload = Message.from("moved send");
            assertTrue(
                    target.enqueueRemoteSpotLazy(
                            origin,
                            header,
                            MetadataFrame.getDefaultInstance(),
                            () ->
                                    ZLinkServiceFrozenRecordCodec.encodeSpot(
                                            origin,
                                            origin,
                                            header,
                                            MetadataFrame.getDefaultInstance(),
                                            new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                                    "moved",
                                                    "application/octet-stream",
                                                    new byte[] {1})),
                            0,
                            List.of(payload),
                            null,
                            ignored -> {},
                            queued::completeExceptionally,
                            payload::close));
            assertEquals(41L, queued.get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void onlyAnObjectThatEndsHereEndsTheRecordOfItsMove() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("ended-target");
            node.setRoutingId(nodeRid);
            node.setBind("inproc://ended-target-" + System.nanoTime());
            node.start();
            var target = (ZLinkJavaRawSpotNode) node.spotNode();
            var moved =
                    new MovedHere(
                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                    RoutingId.from("origin"), 23, "origin-owner", 1));
            target.setRelocationStagingIngressHandler(moved);
            var actors = new ArrayList<ZLinkBackendActorRef>();
            for (var id : List.of("left-actor", "ended-actor")) {
                try (Message create = Message.from("create")) {
                    actors.add(target.createActor(id, create));
                }
                target.rememberActorAuthority(
                        actors.getLast(), 41, 1, target.localNodeGeneration());
            }
            target.setMessageFollowRelayHandler(
                    new ZLinkInternalSpotNode.MessageFollowRelayHandler() {
                        @Override
                        public boolean hasSource(String actorId) {
                            return actorId.equals("left-actor");
                        }

                        @Override
                        public boolean handle(
                                RoutingId sourceNodeRid,
                                long sourceNodeGeneration,
                                ZLinkServiceM6BWireCodec.ActorMessage header,
                                WireRecord acceptedJournalRecord,
                                List<Message> parts,
                                String contentType,
                                java.util.function.Consumer<List<Message>> reply,
                                java.util.function.Consumer<Throwable> failure,
                                Runnable terminalRelease) {
                            return false;
                        }
                    });
            for (var actor : actors) {
                target.destroyActor(actor, Duration.ofSeconds(5))
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
            }
            assertEquals(List.of("ended-actor"), moved.ended);

            var left = target.createSpot("left-spot");
            left.rememberSpotAuthority(nodeRid, "left-spot", left.lifecycleGeneration(), 41, 1);
            target.installRelocationSpotForward(
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "left-spot",
                            left.lifecycleGeneration(),
                            nodeRid,
                            node.lifecycleGeneration(),
                            41,
                            1),
                    new ZLinkServiceM6BWireCodec.SpotRouteFence(
                            "left-spot",
                            left.lifecycleGeneration(),
                            RoutingId.from("next"),
                            5,
                            42,
                            1),
                    Duration.ofSeconds(30));
            var ended = target.createSpot("ended-spot");
            ended.rememberSpotAuthority(nodeRid, "ended-spot", ended.lifecycleGeneration(), 41, 1);
            left.close();
            // A move back to this node that is aborted opens and closes the same Spot again.
            target.createSpot("left-spot", left.lifecycleGeneration()).close();
            ended.close();
            assertEquals(List.of("ended-actor", "ended-spot"), moved.ended);
        }
    }

    /** A target that accepts generation 40 from the origin as its current generation 41. */
    private static final class MovedHere
            implements ZLinkInternalSpotNode.RelocationStagingIngressHandler {
        private final ZLinkInternalMeshNode.PeerAuthorityFence origin;
        private final List<String> ended = new ArrayList<>();

        private MovedHere(ZLinkInternalMeshNode.PeerAuthorityFence origin) {
            this.origin = origin;
        }

        @Override
        public long currentOwnerGeneration(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                boolean actor,
                String objectId,
                long objectGeneration,
                long ownerGeneration) {
            return source.equals(origin) && ownerGeneration == 40 ? 41 : ownerGeneration;
        }

        @Override
        public void objectEnded(boolean actor, String objectId, long objectGeneration) {
            ended.add(objectId);
        }

        @Override
        public boolean handleSpot(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.SpotMessage header,
                MetadataFrame metadata,
                java.util.function.Supplier<WireRecord> acceptedRecord,
                int acceptedRecordSizeHint,
                List<Message> parts,
                String contentType,
                java.util.function.Consumer<List<Message>> reply,
                java.util.function.Consumer<Throwable> failure) {
            return false;
        }

        @Override
        public boolean handleActor(
                ZLinkInternalMeshNode.PeerAuthorityFence source,
                ZLinkServiceM6BWireCodec.ActorMessage header,
                java.util.function.Supplier<WireRecord> acceptedRecord,
                List<Message> parts,
                String contentType,
                java.util.function.Consumer<List<Message>> reply,
                java.util.function.Consumer<Throwable> failure) {
            return false;
        }
    }

    private static boolean offerMovedRequest(
            ZLinkJavaRawSpotNode target,
            ZLinkInternalMeshNode.PeerAuthorityFence source,
            ZLinkBackendActorRef actor,
            long ownerGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionTail session,
            java.util.function.Consumer<Throwable> failure) {
        var header =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        true,
                        5L,
                        1,
                        1,
                        1,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                actor, target.localNodeGeneration(), ownerGeneration, 1),
                        session);
        try (var payload = Message.from("moved request")) {
            return target.enqueueRemoteActor(
                    source,
                    header,
                    () ->
                            ZLinkServiceFrozenRecordCodec.encodeActor(
                                    source,
                                    source,
                                    header,
                                    Map.of(),
                                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                            "moved", "application/octet-stream", new byte[] {1})),
                    List.of(payload),
                    null,
                    ignored -> {},
                    failure);
        }
    }

    @Test
    void duplicateBindCallbackAcceptsRejectsTimesOutAndDefaultsToLaterSession() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId ownerRid = RoutingId.from("jvm-m6b-duplicate-owner");
            node.setRoutingId(RoutingId.from("jvm-m6b-duplicate-actor-node"));
            node.setBind("inproc://jvm-m6b-duplicate-" + System.nanoTime());
            node.start();
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) node.spotNode();
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = target.createActor("duplicate-bind-actor", create);
            }
            target.rememberActorAuthority(actor, 41, 1, target.localNodeGeneration());
            var route =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, node.lifecycleGeneration(), 41, 1);
            var ownerTurn = new ZLinkStateLane();
            var callbackPresent = new AtomicBoolean();
            var callbackDecision =
                    new AtomicReference<CompletionStage<Optional<String>>>(
                            CompletableFuture.completedFuture(Optional.empty()));
            var callbackCancellation =
                    new AtomicReference<
                            systems.zlink.framework.actors.ZLinkActorCallbackCancellation>();
            var currentIdentity =
                    new AtomicReference<
                            systems.zlink.framework.actors.ZLinkSessionBindingIdentity>();
            var incomingIdentity =
                    new AtomicReference<
                            systems.zlink.framework.actors.ZLinkSessionBindingIdentity>();
            target.setRemoteSessionBindingOwner(
                    (spotNode, actorRef, transition) ->
                            ownerTurn
                                    .runAsync(
                                            () ->
                                                    transition.apply(
                                                            new ZLinkInternalSpotNode
                                                                    .RemoteSessionBindingTransition() {
                                                                @Override
                                                                public void bind(
                                                                        ZLinkInternalSpotNode
                                                                                        .BoundSessionRoute
                                                                                accepted) {}

                                                                @Override
                                                                public void retire(
                                                                        ZLinkInternalSpotNode
                                                                                        .BoundSessionRoute
                                                                                retired) {}

                                                                @Override
                                                                public CompletionStage<
                                                                                Optional<String>>
                                                                        decideDuplicateBind(
                                                                                systems.zlink
                                                                                                .framework
                                                                                                .actors
                                                                                                .ZLinkSessionBindingIdentity
                                                                                        incoming,
                                                                                RoutingId
                                                                                        incomingSessionRid,
                                                                                Runnable
                                                                                        callbackStarted,
                                                                                systems.zlink
                                                                                                .framework
                                                                                                .actors
                                                                                                .ZLinkActorCallbackCancellation
                                                                                        cancellation) {
                                                                    assertTrue(
                                                                            ownerTurn.isOnLane());
                                                                    var currentRoute =
                                                                            target
                                                                                    .boundSessionRoute(
                                                                                            actorRef);
                                                                    if (currentRoute.isEmpty()
                                                                            || currentRoute
                                                                                    .orElseThrow()
                                                                                    .isSamePhysicalSession(
                                                                                            incoming,
                                                                                            incomingSessionRid)) {
                                                                        return CompletableFuture
                                                                                .completedFuture(
                                                                                        Optional
                                                                                                .empty());
                                                                    }
                                                                    currentIdentity.set(
                                                                            currentRoute
                                                                                    .orElseThrow()
                                                                                    .sessionBindingIdentity());
                                                                    incomingIdentity.set(incoming);
                                                                    callbackCancellation.set(
                                                                            cancellation);
                                                                    if (callbackPresent.get()) {
                                                                        callbackStarted.run();
                                                                        return callbackDecision
                                                                                .get();
                                                                    }
                                                                    return ZLinkInternalSpotNode
                                                                            .RemoteSessionBindingTransition
                                                                            .super
                                                                            .decideDuplicateBind(
                                                                                    incoming,
                                                                                    incomingSessionRid,
                                                                                    callbackStarted,
                                                                                    cancellation);
                                                                }
                                                            }))
                                    .thenCompose(stage -> stage),
                    Duration.ofMillis(40));

            var replies = new LinkedBlockingQueue<ZLinkServiceM6BWireCodec.BoundSessionBindReply>();
            var first =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    1, route, RoutingId.from("session-current"), true, 1),
                            replies::add);
            assertTrue(first.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    RequestResult.OK.value(), replies.poll(5, TimeUnit.SECONDS).terminalResult());

            callbackPresent.set(true);
            callbackDecision.set(CompletableFuture.completedFuture(Optional.empty()));
            var accepted =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    2, route, RoutingId.from("session-accepted"), true, 2),
                            replies::add);
            assertTrue(accepted.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    RequestResult.OK.value(), replies.poll(5, TimeUnit.SECONDS).terminalResult());
            assertEquals(
                    new systems.zlink.framework.actors.ZLinkSessionBindingIdentity(ownerRid, 7, 1),
                    currentIdentity.get());
            assertEquals(
                    new systems.zlink.framework.actors.ZLinkSessionBindingIdentity(ownerRid, 7, 2),
                    incomingIdentity.get());
            assertEquals(
                    RoutingId.from("session-accepted"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());

            callbackDecision.set(
                    CompletableFuture.completedFuture(Optional.of("already signed in")));
            var rejected =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    3, route, RoutingId.from("session-rejected"), true, 3),
                            replies::add);
            assertFalse(rejected.toCompletableFuture().get(5, TimeUnit.SECONDS));
            var rejection = replies.poll(5, TimeUnit.SECONDS);
            assertEquals(RequestResult.REJECTED.value(), rejection.terminalResult());
            assertEquals("already signed in", rejection.rejectionMessage());
            assertEquals(
                    RoutingId.from("session-accepted"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());

            callbackDecision.set(CompletableFuture.completedFuture(Optional.of("")));
            var emptyMessageAccepted =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    4, route, RoutingId.from("session-empty-acceptance"), true, 4),
                            replies::add);
            assertTrue(emptyMessageAccepted.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    RequestResult.OK.value(), replies.poll(5, TimeUnit.SECONDS).terminalResult());
            assertEquals(
                    RoutingId.from("session-empty-acceptance"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());

            var lateDecision = new CompletableFuture<Optional<String>>();
            callbackDecision.set(lateDecision);
            var timedOut =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    6, route, RoutingId.from("session-timeout"), true, 6),
                            replies::add);
            var timeoutReply = replies.poll(5, TimeUnit.SECONDS);
            assertEquals(RequestResult.TIMED_OUT.value(), timeoutReply.terminalResult());
            assertTrue(callbackCancellation.get().isCancellationRequested());
            assertEquals(
                    RoutingId.from("session-empty-acceptance"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());
            lateDecision.complete(Optional.empty());
            assertFalse(timedOut.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    RoutingId.from("session-empty-acceptance"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());

            callbackPresent.set(false);
            var withoutCallback =
                    target.applyRemoteStreamBinding(
                            ownerRid,
                            7,
                            ownerRid.toString(),
                            1,
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    7, route, RoutingId.from("session-without-callback"), true, 7),
                            replies::add);
            assertTrue(withoutCallback.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertEquals(
                    RequestResult.OK.value(), replies.poll(5, TimeUnit.SECONDS).terminalResult());
            assertEquals(
                    RoutingId.from("session-without-callback"),
                    target.boundSessionRoute(actor).orElseThrow().sessionRid());
        }
    }

    @Test
    void failedDisconnectUnbindIsTerminalAndSocketCloseDoesNotResubmitIt() throws Exception {
        AtomicInteger unbindAttempts = new AtomicInteger();
        var ended =
                new systems.zlink.framework.errors.ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "durable request target lifecycle ended");
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("ended-unbind-node"));
            var lifecycle =
                    new ZLinkJavaStreamSocket.BoundSessionLifecycle() {
                        @Override
                        public CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bind(
                                RoutingId sessionRid,
                                ZLinkBackendActorRef actor,
                                long generation,
                                Duration timeout) {
                            return CompletableFuture.completedFuture(
                                    new ZLinkServiceM6BWireCodec.BoundSessionBindReply(
                                            1,
                                            0,
                                            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                            generation,
                                            1));
                        }

                        @Override
                        public CompletionStage<Void> unbind(
                                RoutingId sessionRid,
                                ZLinkBackendActorRef actor,
                                long generation,
                                Duration timeout) {
                            unbindAttempts.incrementAndGet();
                            return CompletableFuture.failedFuture(ended);
                        }
                    };
            var stream =
                    new ZLinkJavaStreamSocket(context.createStreamSocket(), node, null, lifecycle);
            try {
                stream.startSessionService();
                var session = RoutingId.from("ended-unbind-session");
                var actor =
                        new ZLinkBackendActorRef(
                                RoutingId.from("ended-actor-node"), "ended-actor", 1);
                stream.bindActor(session, actor, 1, 1)
                        .submit(Duration.ofSeconds(1))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);

                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        stream.unbindActor(session, actor.actorId())
                                                .submit(Duration.ofSeconds(1))
                                                .toCompletableFuture()
                                                .get(1, TimeUnit.SECONDS));
                assertEquals(ended, failure.getCause());
                assertDoesNotThrow(stream::close);
                assertEquals(1, unbindAttempts.get());
            } finally {
                stream.close();
            }
        }
    }

    @Test
    void streamCloseDoesNotRunShutdownSpecificUnbindWhenRemoteRouteIsGone() throws Exception {
        AtomicInteger unbindAttempts = new AtomicInteger();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("disconnected-close-node"));
            ZLinkJavaStreamSocket.BoundSessionLifecycle lifecycle =
                    new ZLinkJavaStreamSocket.BoundSessionLifecycle() {
                        @Override
                        public CompletionStage<ZLinkServiceM6BWireCodec.BoundSessionBindReply> bind(
                                RoutingId sessionRid,
                                systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendActorRef
                                        actor,
                                long bindingGeneration,
                                Duration timeout) {
                            return CompletableFuture.completedFuture(
                                    new ZLinkServiceM6BWireCodec.BoundSessionBindReply(
                                            1,
                                            0,
                                            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE,
                                            bindingGeneration,
                                            1));
                        }

                        @Override
                        public CompletionStage<Void> unbind(
                                RoutingId sessionRid,
                                systems.zlink.framework.runtime.internal.backend
                                                .ZLinkBackendActorRef
                                        actor,
                                long bindingGeneration,
                                Duration timeout) {
                            unbindAttempts.incrementAndGet();
                            return CompletableFuture.failedFuture(
                                    new ZLinkFrameworkException(
                                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                            "remote binding route did not reply",
                                            new ZlinkRequestException(RequestResult.TIMED_OUT)));
                        }
                    };
            var stream =
                    new ZLinkJavaStreamSocket(context.createStreamSocket(), node, null, lifecycle);
            stream.startSessionService();
            stream.bindActor(
                            RoutingId.from("disconnected-close-session"),
                            new systems.zlink.framework.runtime.internal.backend
                                    .ZLinkBackendActorRef(
                                    RoutingId.from("disconnected-close-actor-node"),
                                    "disconnected-close-actor",
                                    1),
                            1,
                            1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);

            assertDoesNotThrow(stream::close);
            assertEquals(0, unbindAttempts.get());
        }
    }

    private static void assertBoundIngressAccepted(
            ZLinkJavaRawSpotNode target,
            RoutingId ownerRid,
            long ownerGeneration,
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            RoutingId sessionRid,
            long bindingGeneration,
            long sequence) {
        Message payload = Message.from("bound-ingress");
        boolean accepted =
                target.enqueueRemoteActor(
                        ownerRid,
                        ownerGeneration,
                        new ZLinkServiceM6BWireCodec.ActorMessage(
                                false,
                                null,
                                null,
                                route,
                                new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                        sessionRid, bindingGeneration, sequence)),
                        List.of(payload),
                        null);
        if (!accepted) {
            payload.close();
        }
        assertTrue(accepted);
    }

    private static void assertBoundIngressRejected(
            ZLinkJavaRawSpotNode target,
            RoutingId ownerRid,
            long ownerGeneration,
            ZLinkServiceM6BWireCodec.ActorRouteFence route,
            RoutingId sessionRid,
            long bindingGeneration,
            long sequence) {
        try (Message payload = Message.from("stale-bound-ingress")) {
            assertFalse(
                    target.enqueueRemoteActor(
                            ownerRid,
                            ownerGeneration,
                            new ZLinkServiceM6BWireCodec.ActorMessage(
                                    false,
                                    null,
                                    null,
                                    route,
                                    new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                            sessionRid, bindingGeneration, sequence)),
                            List.of(payload),
                            null));
        }
    }

    @Test
    void remoteBoundStreamUsesRawMeshAndExactGenerationFences() throws Exception {
        String endpoint = "inproc://jvm-m6b-bound-stream-" + System.nanoTime();
        RoutingId actorNodeRid = RoutingId.from("jvm-m6b-bound-actor-node");
        RoutingId sessionNodeRid = RoutingId.from("jvm-m6b-bound-session-node");
        RoutingId sessionRid = RoutingId.from("jvm-m6b-bound-session");
        CopyOnWriteArrayList<String> pushed = new CopyOnWriteArrayList<>();
        CopyOnWriteArrayList<Integer> pushedSlots = new CopyOnWriteArrayList<>();
        AtomicInteger boundPushCalls = new AtomicInteger();
        CompletableFuture<Boolean> firstBoundPushSettlement = new CompletableFuture<>();
        try (var context = Zlink.createContext();
                var actorNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var sessionNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                sessionNode,
                                (rid, parts, flags) -> {
                                    assertEquals(sessionRid, rid);
                                    ZLinkStreamFrameCodec.DecodedFrame decoded =
                                            ZLinkStreamFrameCodec.tryDecode(
                                                            parts.getLast().toByteArray())
                                                    .orElseThrow();
                                    pushedSlots.add(
                                            ZLinkStreamHeaderCodec.decodeOrPlain(decoded.header())
                                                    .actorSlot()
                                                    .orElseThrow());
                                    pushed.add(new String(decoded.body(), StandardCharsets.UTF_8));
                                    return true;
                                })) {
            actorNode.setRoutingId(actorNodeRid);
            actorNode.setBind(endpoint);
            sessionNode.setRoutingId(sessionNodeRid);
            sessionNode.setBind("inproc://jvm-m6b-bound-session-owner-" + System.nanoTime());
            actorNode.start();
            sessionNode.start();
            actorNode.confirmLocalOwnerFence(
                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                            actorNodeRid,
                            actorNode.lifecycleGeneration(),
                            "jvm-m6b-bound-actor-owner",
                            1));
            acceptExactSource(actorNode, sessionNodeRid, sessionNode.lifecycleGeneration());
            sessionNode.connectPeer(endpoint, actorNodeRid);

            ZLinkBackendSpot entry = actorNode.spotNode().entrySpot();
            CompletableFuture<RoutingId> ingress = new CompletableFuture<>();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() != ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            return;
                        }
                        var received = info.actorMessages().getFirst();
                        ingress.complete(received.sourceSessionRid());
                        info.actorMessages()
                                .forEach(
                                        systems.zlink.framework.runtime.internal.backend
                                                        .ZLinkBackendActorReceived
                                                ::close);
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = actorNode.spotNode().createActor("actor-bound-remote", create);
            }
            actorNode
                    .spotNode()
                    .rememberActorAuthority(actor, 73, 1, actorNode.lifecycleGeneration());
            sessionNode
                    .spotNode()
                    .rememberActorAuthority(actor, 73, 1, actorNode.lifecycleGeneration());

            awaitAdmitted(sessionNode, actorNodeRid);
            // The first bound push below travels in the reverse direction.
            // Admission is directional, so the session->actor readiness used
            // for bind does not prove actor->session submission is ready.
            awaitAdmitted(actorNode, sessionNodeRid);
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();

            stream.startSessionService();
            ZLinkBackendStreamSocket ownerStream =
                    (ZLinkBackendStreamSocket)
                            Proxy.newProxyInstance(
                                    ZLinkBackendStreamSocket.class.getClassLoader(),
                                    new Class<?>[] {ZLinkBackendStreamSocket.class},
                                    (proxy, method, arguments) -> {
                                        if (method.getName().equals("requestBoundActor")) {
                                            return CompletableFuture.completedFuture(List.of());
                                        }
                                        if (method.getName().equals("admitActorBound")) {
                                            return java.lang.reflect.InvocationHandler
                                                    .invokeDefault(proxy, method, arguments);
                                        }
                                        if (method.getName().equals("sendAsync")
                                                && arguments[1] instanceof ZLinkStreamHeader header
                                                && header.kind()
                                                        == ZLinkStreamMessageKind.CONTROL) {
                                            return CompletableFuture.completedFuture(null);
                                        }
                                        try {
                                            return method.invoke(stream, arguments);
                                        } catch (InvocationTargetException failure) {
                                            throw failure.getCause();
                                        }
                                    });
            var sessionOwner =
                    new ZLinkSessionActorsRuntime(
                            sessionNode.spotNode(),
                            ownerStream,
                            sessionRid,
                            null,
                            new ZLinkStringMessageSerializer(),
                            null,
                            true,
                            ZLinkStreamCodec.RAW,
                            null,
                            Duration.ofSeconds(30),
                            sessionNode::bindingGenerationSeed,
                            null,
                            () -> true,
                            Map.of("mesh", sessionNode.spotNode()),
                            ignored -> {});
            sessionNode.setBoundSessionSendHandler(
                    (sourceNodeRid, sourceNodeGeneration, command, payload, traceDrops) -> {
                        boolean accepted =
                                sessionOwner
                                        .acceptBoundSessionSendAsync(command, payload)
                                        .toCompletableFuture()
                                        .join();
                        return boundPushCalls.incrementAndGet() == 1
                                ? firstBoundPushSettlement
                                : CompletableFuture.completedFuture(accepted);
                    });
            long firstBindingGeneration = sessionNode.bindingGenerationSeed();
            sessionOwner
                    .bind(
                            new ActorRef(
                                    actor.actorId(), actor.generation(), "mesh", actor.nodeRid()))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            try (Message message = Message.from("ingress")) {
                assertTrue(
                        stream.sendBoundActor(
                                sessionRid,
                                actor.actorId(),
                                List.of(message),
                                SendFlags.DONT_WAIT));
            }
            assertEquals(sessionRid, ingress.get(1, TimeUnit.SECONDS));

            sessionNode
                    .spotNode()
                    .rememberActorAuthority(actor, 74, 1, actorNode.lifecycleGeneration());
            try (Message push =
                    Message.from(
                            ZLinkStreamFrameCodec.encode(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    Optional.empty(),
                                    "Push",
                                    "push-one".getBytes(StandardCharsets.UTF_8)))) {
                actorNode
                        .spotNode()
                        .sendRemoteActorBoundSession(actor, List.of(push))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
            }
            try (Message push =
                    Message.from(
                            ZLinkStreamFrameCodec.encode(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    Optional.empty(),
                                    "Push",
                                    "push-after-unsettled".getBytes(StandardCharsets.UTF_8)))) {
                actorNode
                        .spotNode()
                        .sendRemoteActorBoundSession(actor, List.of(push))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
            }
            while (boundPushCalls.get() < 2 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(
                    2,
                    boundPushCalls.get(),
                    "raw mesh polling must not wait for application delivery settlement");
            firstBoundPushSettlement.complete(true);
            while (pushed.isEmpty() && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(List.of("push-one", "push-after-unsettled"), pushed);
            assertEquals(List.of(1, 1), pushedSlots);
            sessionNode
                    .spotNode()
                    .rememberActorAuthority(actor, 73, 1, actorNode.lifecycleGeneration());

            sessionOwner
                    .bind(
                            new ActorRef(
                                    actor.actorId(), actor.generation(), "mesh", actor.nodeRid()))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            ZLinkJavaRawSpotNode target = (ZLinkJavaRawSpotNode) actorNode.spotNode();
            var currentRoute =
                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                            actor, actorNode.lifecycleGeneration(), 73, 1);
            try (Message packet =
                    Message.from(
                            ZLinkStreamFrameCodec.encode(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    Optional.empty(),
                                    "Push",
                                    "current".getBytes(StandardCharsets.UTF_8)))) {
                assertTrue(
                        sessionOwner
                                .acceptBoundSessionSendAsync(
                                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                                currentRoute, firstBindingGeneration),
                                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                                                List.of(packet)))
                                .toCompletableFuture()
                                .join());
                assertFalse(
                        sessionOwner
                                .acceptBoundSessionSendAsync(
                                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                                currentRoute, firstBindingGeneration + 1),
                                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                                                List.of(packet)))
                                .toCompletableFuture()
                                .join());
                assertFalse(
                        sessionOwner
                                .acceptBoundSessionSendAsync(
                                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                        new systems.zlink.framework.runtime.internal
                                                                .backend.ZLinkBackendActorRef(
                                                                actorNodeRid,
                                                                actor.actorId(),
                                                                actor.generation() + 1),
                                                        actorNode.lifecycleGeneration(),
                                                        73,
                                                        1),
                                                firstBindingGeneration + 1),
                                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                                                List.of(packet)))
                                .toCompletableFuture()
                                .join());
                assertFalse(
                        sessionOwner
                                .acceptBoundSessionSendAsync(
                                        new ZLinkServiceM6BWireCodec.BoundSessionSend(
                                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                        actor,
                                                        actorNode.lifecycleGeneration(),
                                                        74,
                                                        1),
                                                firstBindingGeneration + 1),
                                        ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(
                                                List.of(packet)))
                                .toCompletableFuture()
                                .join());
            }
            assertEquals(List.of("push-one", "push-after-unsettled", "current"), pushed);
            assertEquals(List.of(1, 1, 1), pushedSlots);

            try (Message payload = Message.from("current-ingress")) {
                assertTrue(
                        target.enqueueRemoteActor(
                                sessionNodeRid,
                                sessionNode.lifecycleGeneration(),
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false,
                                        null,
                                        null,
                                        currentRoute,
                                        new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                                sessionRid, firstBindingGeneration, 10)),
                                List.of(payload),
                                null));
                assertFalse(
                        target.enqueueRemoteActor(
                                sessionNodeRid,
                                sessionNode.lifecycleGeneration() + 1,
                                new ZLinkServiceM6BWireCodec.ActorMessage(
                                        false,
                                        null,
                                        null,
                                        currentRoute,
                                        new ZLinkServiceM6BWireCodec.BoundSessionTail(
                                                sessionRid, firstBindingGeneration + 1, 11)),
                                List.of(payload),
                                null));
            }

            assertTrue(
                    acceptRemoteStreamBinding(
                            target,
                            sessionNodeRid,
                            sessionNode.lifecycleGeneration(),
                            new ZLinkServiceM6BWireCodec.BoundSessionBind(
                                    999, currentRoute, sessionRid, false, firstBindingGeneration)));
            try (Message push =
                    Message.from(
                            ZLinkStreamFrameCodec.encode(
                                    ZLinkStreamMessageKind.SEND,
                                    ZLinkStreamCodec.RAW,
                                    Optional.empty(),
                                    "Push",
                                    "push-two".getBytes(StandardCharsets.UTF_8)))) {
                actorNode
                        .spotNode()
                        .sendRemoteActorBoundSession(actor, List.of(push))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
            }
            while (pushed.size() < 4 && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertEquals(
                    List.of("push-one", "push-after-unsettled", "current", "push-two"), pushed);
            assertEquals(List.of(1, 1, 1, 1), pushedSlots);

            stream.unbindActor(sessionRid, actor.actorId())
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            try (Message late = Message.from("late")) {
                ExecutionException lateFailure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        actorNode
                                                .spotNode()
                                                .sendRemoteActorBoundSession(actor, List.of(late))
                                                .toCompletableFuture()
                                                .get(1, TimeUnit.SECONDS));
                assertEquals(
                        SubmitResult.NOT_FOUND,
                        ((ZlinkSubmitException) lateFailure.getCause()).getResult());
            }
            assertEquals(4, pushed.size());
        }
    }

    @Test
    void instanceSpotColdActivationJoinsAndPreservesStableType() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("jvm-m6b-instance-node"));
            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            String spotId = "jvm-m6b-instance";
            spots.registerInstanceSpotType("alpha");

            var first =
                    spots.activateInstanceSpot(instanceRoute(node, spotId, 1), null)
                            .toCompletableFuture();
            var joined =
                    spots.activateInstanceSpot(instanceRoute(node, spotId, 1), "alpha")
                            .toCompletableFuture();
            assertTrue(
                    first.get(1, TimeUnit.SECONDS).spot()
                            == joined.get(1, TimeUnit.SECONDS).spot());
            long firstGeneration = first.get(1, TimeUnit.SECONDS).spot().lifecycleGeneration();

            spots.registerInstanceSpotType("beta");
            assertThrows(
                    IllegalStateException.class,
                    () -> spots.activateInstanceSpot(instanceRoute(node, spotId, 1), "beta"));
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            spots.activateInstanceSpot(
                                    instanceRoute(node, "jvm-m6b-instance-ambiguous", 1), null));

            assertTrue(spots.closeInstanceSpot(spotId, firstGeneration));
            var reactivated =
                    spots.activateInstanceSpot(instanceRoute(node, spotId, 2), null)
                            .toCompletableFuture()
                            .get(1, TimeUnit.SECONDS);
            assertEquals("alpha", reactivated.stableType());
            assertTrue(reactivated.spot().lifecycleGeneration() > firstGeneration);
        }
    }

    @Test
    void joinedInstanceActivationIsRegisteredWhenItCompletes() throws Exception {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("jvm-m6b-instance-join-node"));
            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) node.spotNode();
            String spotId = "jvm-m6b-instance-join";
            spots.registerInstanceSpotType("alpha");

            var first =
                    spots.activateInstanceSpot(instanceRoute(node, spotId, 1), null)
                            .toCompletableFuture();
            // The join's completion continuation observes the registry the moment it runs.
            var closedOnJoin =
                    spots.activateInstanceSpot(instanceRoute(node, spotId, 1), "alpha")
                            .thenApply(
                                    joined ->
                                            spots.closeInstanceSpot(
                                                    spotId, joined.spot().lifecycleGeneration()))
                            .toCompletableFuture();

            first.get(1, TimeUnit.SECONDS);
            assertTrue(
                    closedOnJoin.get(1, TimeUnit.SECONDS),
                    "the joined activation completed before its registry entry was Ready");
        }
    }

    @Test
    void acceptedInstanceSpotRequestCompletesAfterAdmissionSeals() throws Exception {
        String endpoint = "inproc://jvm-m6b-closing-instance-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("jvm-m6b-closing-target");
        RoutingId sourceRid = RoutingId.from("jvm-m6b-closing-source");
        String spotId = "jvm-m6b-closing-spot";
        CompletableFuture<Void> queued = new CompletableFuture<>();
        CompletableFuture<Void> released = new CompletableFuture<>();
        AtomicReference<ZLinkBackendReceived> acceptedRoute = new AtomicReference<>();
        var admission = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
        try (var context = Zlink.createContext();
                var targetNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var sourceNode = new ZLinkJavaRawMeshNode(context, "mesh")) {
            targetNode.setRoutingId(targetRid);
            targetNode.setBind(endpoint);
            sourceNode.setRoutingId(sourceRid);
            sourceNode.setBind("inproc://jvm-m6b-closing-source-" + System.nanoTime());
            targetNode.start();
            sourceNode.start();
            sourceNode.connectPeer(endpoint, targetRid);
            awaitAdmitted(sourceNode, targetRid);

            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) targetNode.spotNode();
            spots.registerInstanceSpotType(
                    "orders",
                    (type, route, spot) -> {
                        spot.onDispatchEvent(
                                new systems.zlink.framework.runtime.internal.backend
                                        .ZLinkInternalAsyncSpotDispatchHandler() {
                                    @Override
                                    public CompletionStage<Void> handleAsync(
                                            ZLinkBackendSpotDispatchInfo info) {
                                        return CompletableFuture.completedFuture(null);
                                    }

                                    @Override
                                    public CompletionStage<Void> handleRoute(
                                            ZLinkBackendReceived received,
                                            java.util.concurrent.CompletableFuture<Void>
                                                    requestAdmission) {
                                        return admission.enqueue(
                                                () -> {
                                                    acceptedRoute.set(received);
                                                    queued.complete(null);
                                                    return released;
                                                },
                                                null);
                                    }
                                });
                        return CompletableFuture.completedFuture(null);
                    });
            var route =
                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                            targetRid,
                            targetNode.lifecycleGeneration(),
                            spotId,
                            41,
                            "owner-a",
                            17,
                            9,
                            "store-3");
            spots.registerInstanceSpotAuthority("orders", route);

            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("queued")) {
                var request =
                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                        sourceNode,
                                        route,
                                        "orders",
                                        null,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(10),
                                        null)
                                .toCompletableFuture();
                queued.get(2, TimeUnit.SECONDS);
                ZLinkBackendSpot spot = spots.localSpot(spotId);
                assertNotNull(spot);
                admission.sealClosingAdmission();
                ZLinkBackendReceived accepted = acceptedRoute.get();
                assertNotNull(accepted);
                try (accepted;
                        Message response = Message.from("accepted")) {
                    accepted.reply().accept(List.of(response));
                }
                released.complete(null);
                List<Message> replies = request.get(2, TimeUnit.SECONDS);
                try {
                    assertEquals("accepted", replies.getFirst().toUtf8String());
                } finally {
                    replies.forEach(Message::close);
                }
            }
        }
    }

    @Test
    void instanceSpotRequestAfterAdmissionSealsGetsFailureReply() throws Exception {
        String endpoint = "inproc://jvm-m6b-sealed-instance-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("jvm-m6b-sealed-target");
        RoutingId sourceRid = RoutingId.from("jvm-m6b-sealed-source");
        String spotId = "jvm-m6b-sealed-spot";
        try (var context = Zlink.createContext();
                var targetNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var sourceNode = new ZLinkJavaRawMeshNode(context, "mesh")) {
            targetNode.setRoutingId(targetRid);
            targetNode.setBind(endpoint);
            sourceNode.setRoutingId(sourceRid);
            sourceNode.setBind("inproc://jvm-m6b-sealed-source-" + System.nanoTime());
            targetNode.start();
            sourceNode.start();
            sourceNode.connectPeer(endpoint, targetRid);
            awaitAdmitted(sourceNode, targetRid);

            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) targetNode.spotNode();
            spots.registerInstanceSpotType("orders");
            var route =
                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                            targetRid,
                            targetNode.lifecycleGeneration(),
                            spotId,
                            41,
                            "owner-a",
                            17,
                            9,
                            "store-3");
            spots.registerInstanceSpotAuthority("orders", route);
            ZLinkBackendSpot spot =
                    spots.activateInstanceSpot(route, "orders")
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS)
                            .spot();
            var admission = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
            spot.onDispatchEvent(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received,
                                java.util.concurrent.CompletableFuture<Void> requestAdmission) {
                            return admission.enqueue(
                                    () -> CompletableFuture.completedFuture(null), null);
                        }
                    });
            admission.sealClosingAdmission();

            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("late")) {
                var request =
                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpot(
                                        sourceNode,
                                        route,
                                        "orders",
                                        null,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(10),
                                        null)
                                .toCompletableFuture();
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class, () -> request.get(2, TimeUnit.SECONDS));
                assertTrue(failure.getCause() instanceof ZLinkFrameworkException);
                assertEquals(
                        ZLinkFrameworkErrorKind.REJECTED,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
            }
        }
    }

    @Test
    void remoteRawInstanceRequestEndsOnOperationDeadline() throws Exception {
        assertRawInstanceRequestEndsOnOperationDeadline();
    }

    private static void assertRawInstanceRequestEndsOnOperationDeadline() throws Exception {
        String endpoint = "inproc://jvm-m6b-operation-deadline-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("jvm-m6b-operation-deadline-target");
        RoutingId sourceRid = RoutingId.from("jvm-m6b-operation-deadline-source");
        String spotId = "jvm-m6b-operation-deadline-spot";
        try (var context = Zlink.createContext();
                var targetNode = new ZLinkJavaRawMeshNode(context, "mesh");
                var sourceNode = new ZLinkJavaRawMeshNode(context, "mesh")) {
            targetNode.setRoutingId(targetRid);
            targetNode.setBind(endpoint);
            targetNode.setObjectRole(ZLinkMeshNodeObjectRole.SERVER);
            sourceNode.setRoutingId(sourceRid);
            sourceNode.setBind("inproc://jvm-m6b-operation-deadline-source-" + System.nanoTime());
            targetNode.start();
            sourceNode.start();
            sourceNode.connectPeer(endpoint, targetRid);
            awaitAdmitted(sourceNode, targetRid);

            ZLinkJavaRawSpotNode spots = (ZLinkJavaRawSpotNode) targetNode.spotNode();
            spots.registerInstanceSpotType("orders");
            var route = instanceRoute(targetNode, spotId, 41);
            spots.registerInstanceSpotAuthority("orders", route);
            spots.activateInstanceSpot(route, "orders")
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);

            ZLinkInternalMeshNode sender = sourceNode;
            try (Message packet = Message.from("Packet");
                    Message payload = Message.from("held")) {
                var submission =
                        ZLinkJavaRawMeshNodeTestAccess.requestInstanceSpotUntilOperationTimeout(
                                        sender,
                                        route,
                                        "orders",
                                        null,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofMillis(300))
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS);
                var operationFailure =
                        assertThrows(
                                ExecutionException.class,
                                () -> submission.operation().get(3, TimeUnit.SECONDS));
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, operationFailure.getCause())
                                .kind());
                var producerFailure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        submission
                                                .producer()
                                                .toCompletableFuture()
                                                .get(1, TimeUnit.SECONDS));
                assertTrue(
                        producerFailure.getCause() instanceof ZLinkFrameworkException,
                        producerFailure.getCause().toString());
                assertEquals(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        assertInstanceOf(ZLinkFrameworkException.class, producerFailure.getCause())
                                .kind());
            }
        }
    }

    @Test
    void sealedSpotRejectsNewRouteWhileAcceptedRouteRemainsDrainable() {
        ZLinkJavaRawSpot spot = new ZLinkJavaRawSpot(null, "failed-close-spot", 1);
        var admission = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
        CompletableFuture<ZLinkBackendReceived> acceptedRoute = new CompletableFuture<>();
        CompletableFuture<Void> released = new CompletableFuture<>();
        spot.onDispatchEvent(
                new systems.zlink.framework.runtime.internal.backend
                        .ZLinkInternalAsyncSpotDispatchHandler() {
                    @Override
                    public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> handleRoute(
                            ZLinkBackendReceived received,
                            java.util.concurrent.CompletableFuture<Void> requestAdmission) {
                        return admission.enqueue(
                                () -> {
                                    acceptedRoute.complete(received);
                                    return released;
                                },
                                null);
                    }

                    @Override
                    public Boolean handleTopic(ZLinkBackendTopicMessage message) {
                        boolean accepted =
                                admission.tryEnqueue(() -> CompletableFuture.completedFuture(null));
                        message.parts().forEach(Message::close);
                        return accepted;
                    }
                });

        AtomicReference<String> reply = new AtomicReference<>();
        try (Message request = Message.from("request");
                Message response = Message.from("accepted")) {
            ZLinkBackendReceived received =
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            MetadataFrame.getDefaultInstance(),
                            null,
                            List.of(request),
                            parts -> reply.set(parts.getFirst().toUtf8String()),
                            () -> {},
                            "application/json");
            spot.enqueueRoute(received, null);
            acceptedRoute.join();
            admission.sealClosingAdmission();
            ZLinkBackendReceived late =
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.empty(),
                            Optional.empty(),
                            Optional.empty(),
                            MetadataFrame.getDefaultInstance(),
                            null,
                            List.of(Message.from("late")),
                            parts -> {},
                            () -> {},
                            "application/json");
            assertEquals(
                    ZLinkFrameworkErrorKind.REJECTED,
                    ((ZLinkFrameworkException)
                                    assertThrows(
                                                    java.util.concurrent.CompletionException.class,
                                                    () ->
                                                            spot.enqueueRoute(late, null)
                                                                    .toCompletableFuture()
                                                                    .join())
                                            .getCause())
                            .kind());
            assertFalse(
                    spot.enqueueTopic(
                            new ZLinkBackendTopicMessage(
                                    Optional.empty(), "updates", List.of(Message.from("late")))));
            try (ZLinkBackendReceived accepted = acceptedRoute.join()) {
                assertNotNull(accepted);
                accepted.reply().accept(List.of(response));
            }
            released.complete(null);
        }
        assertEquals("accepted", reply.get());
    }

    @Test
    void localSendReportsAdmissionWithoutWaitingForAcceptedHandler() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-send-admission-node");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot("send-admission-source");
            ZLinkBackendSpot target = node.spotNode().createSpot("send-admission-target");
            var queue = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
            CompletableFuture<Void> handlerBlock = new CompletableFuture<>();
            target.onDispatchEvent(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            return queue.enqueue(
                                    () -> {
                                        received.close();
                                        return handlerBlock;
                                    },
                                    admission);
                        }
                    });
            try (Message accepted = Message.from("accepted")) {
                source.sendToSpot(
                                nodeRid,
                                target.spotId(),
                                target.lifecycleGeneration(),
                                0L,
                                List.of(accepted))
                        .toCompletableFuture()
                        .join();
            }
            assertFalse(handlerBlock.isDone());
            queue.sealClosingAdmission();
            try (Message rejected = Message.from("rejected")) {
                var failure =
                        assertThrows(
                                java.util.concurrent.CompletionException.class,
                                () ->
                                        source.sendToSpot(
                                                        nodeRid,
                                                        target.spotId(),
                                                        target.lifecycleGeneration(),
                                                        0L,
                                                        List.of(rejected))
                                                .toCompletableFuture()
                                                .join());
                assertEquals(
                        ZLinkFrameworkErrorKind.REJECTED,
                        ((ZLinkFrameworkException) failure.getCause()).kind());
            } finally {
                handlerBlock.complete(null);
            }
        }
    }

    @Test
    void localSendIsAdmittedIntoRelocationHold() {
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            RoutingId nodeRid = RoutingId.from("jvm-m6b-send-relocation-node");
            node.setRoutingId(nodeRid);
            ZLinkBackendSpot source = node.spotNode().createSpot("send-relocation-source");
            ZLinkBackendSpot target = node.spotNode().createSpot("send-relocation-target");
            var queue = new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
            var seal = queue.trySealRelocation().toCompletableFuture().join().orElseThrow();
            target.onDispatchEvent(
                    new systems.zlink.framework.runtime.internal.backend
                            .ZLinkInternalAsyncSpotDispatchHandler() {
                        @Override
                        public CompletionStage<Void> handleAsync(
                                ZLinkBackendSpotDispatchInfo info) {
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public CompletionStage<Void> handleRoute(
                                ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                            return ZLinkSpotCloseCallAccess.enqueueRelocatableLazyRecord(
                                    queue,
                                    () -> ZLinkJavaRawMeshNodeTesting.journal(new byte[] {1}),
                                    1L,
                                    () -> {
                                        received.close();
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    received::close,
                                    admission);
                        }
                    });
            try (Message held = Message.from("held")) {
                source.sendToSpot(
                                nodeRid,
                                target.spotId(),
                                target.lifecycleGeneration(),
                                0L,
                                List.of(held))
                        .toCompletableFuture()
                        .join();
            }
            assertEquals(
                    1,
                    queue.freezeRelocationIngress(seal)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow()
                            .size());
            assertTrue(queue.abortRelocation(seal).toCompletableFuture().join());
        }
    }

    private static MetadataFrame metadataFrame(String key, String value) {
        return MetadataFrame.newBuilder()
                .addItems(MetadataEntry.newBuilder().setKey(key).setValue(value))
                .build();
    }

    private static byte[] payloadBytes(int length, int seed) {
        byte[] payload = new byte[length];
        for (int index = 0; index < payload.length; index++) {
            payload[index] = (byte) (seed + index * 31);
        }
        return payload;
    }

    private static void acceptExactSource(
            ZLinkJavaRawMeshNode target, RoutingId sourceRid, long sourceGeneration) {
        target.setPeerAuthorityResolver(
                (meshName, candidateRid, candidateGeneration) ->
                        CompletableFuture.completedFuture(
                                candidateGeneration > 0
                                        ? Optional.of(
                                                new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                        candidateRid,
                                                        candidateGeneration,
                                                        "test-source-owner",
                                                        1))
                                        : Optional.empty()));
    }

    private static void installActorFollow(
            ZLinkInternalSpotNode source,
            ZLinkServiceM6BWireCodec.ActorRouteFence sourceRoute,
            ZLinkServiceM6BWireCodec.ActorRouteFence targetRoute) {
        source.setMessageFollowRelayHandler(
                (sourceNodeRid,
                        sourceNodeGeneration,
                        header,
                        acceptedJournalRecord,
                        parts,
                        contentType,
                        reply,
                        failure,
                        terminalRelease) -> {
                    if (!sourceRoute.equals(header.target())) {
                        return false;
                    }
                    source.forwardMessageFollowActor(header, targetRoute, parts)
                            .whenComplete(
                                    (replies, relayFailure) -> {
                                        try {
                                            if (relayFailure != null) {
                                                failure.accept(relayFailure);
                                            } else if (!replies.isEmpty()) {
                                                reply.accept(replies);
                                            }
                                        } finally {
                                            terminalRelease.run();
                                        }
                                    });
                    return true;
                });
    }

    private static void awaitOutstandingApplicationLease(
            systems.zlink.contracts.core.Context context, long expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        long outstanding = context.coreHwmBudgetSnapshot().outstandingApplicationLeaseCount();
        while (outstanding != expected && System.nanoTime() < deadline) {
            Thread.sleep(1);
            outstanding = context.coreHwmBudgetSnapshot().outstandingApplicationLeaseCount();
        }
        assertEquals(expected, outstanding);
    }

    private static boolean acceptRemoteStreamBinding(
            ZLinkJavaRawSpotNode node,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionBind command) {
        return acceptRemoteStreamBinding(
                node, sourceNodeRid, sourceNodeGeneration, sourceNodeRid.toString(), 1L, command);
    }

    private static boolean acceptRemoteStreamBinding(
            ZLinkJavaRawSpotNode node,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            String sessionOwnerId,
            long sessionOwnerLeaseGeneration,
            ZLinkServiceM6BWireCodec.BoundSessionBind command) {
        return node.applyRemoteStreamBinding(
                        sourceNodeRid,
                        sourceNodeGeneration,
                        sessionOwnerId,
                        sessionOwnerLeaseGeneration,
                        command,
                        ignored -> {})
                .toCompletableFuture()
                .join();
    }

    private static void installLocalActorAuthority(ZLinkJavaRawMeshNode node) {
        node.setPeerAuthorityResolver(
                (mesh, rid, generation) ->
                        CompletableFuture.completedFuture(
                                Optional.of(
                                        new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                rid,
                                                generation,
                                                "test-owner",
                                                node.localAuthorityLeaseGeneration()))));
        node.refreshLocalAuthorityFence().toCompletableFuture().join();
    }

    private static ZLinkServiceM6BWireCodec.ActorRouteFence actorRoute(
            ZLinkJavaRawMeshNode node, ZLinkBackendActorRef selectedActor) {
        var resident = node.spotNode().actorLookup(selectedActor.actorId());
        return new ZLinkServiceM6BWireCodec.ActorRouteFence(
                selectedActor,
                node.lifecycleGeneration(),
                node.spotNode().actorAuthorityOwnerGeneration(resident),
                node.spotNode().actorAuthorityOwnerLeaseGeneration(resident));
    }

    private static ZLinkServiceM6BWireCodec.InstanceRouteFence instanceRoute(
            ZLinkJavaRawMeshNode node, String spotId, long generation) {
        return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                node.routingId(), 1, spotId, generation, "owner", 1, 1, "version");
    }

    static CompletableFuture<ZLinkBackendReceived> submitSpotRequest(
            ZLinkServiceOperationRegistry registry,
            Duration timeout,
            java.util.function.Function<
                            ZLinkServiceOperationRegistry.Operation<ZLinkBackendReceived>,
                            CompletionStage<ZLinkBackendReceived>>
                    submission) {
        var operation =
                ZLinkServiceOperationRegistry.<ZLinkBackendReceived>prepareOperation(
                        ZLinkServiceOperationIds.next());
        return registry.submit(
                operation, timeout, () -> submission.apply(operation), ZLinkBackendReceived::close);
    }
}
