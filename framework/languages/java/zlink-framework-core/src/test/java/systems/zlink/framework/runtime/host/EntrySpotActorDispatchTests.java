package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.fixtureRecord;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.MethodSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorContext;
import systems.zlink.framework.actors.ZLinkActorFactory;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkSpotActorRequest;
import systems.zlink.framework.handlers.ZLinkSpotActorSend;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntimeTestAccess;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotNodeMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotRouteBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkSpotKind;
import systems.zlink.framework.spots.ZLinkSpotPacketHandler;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.framework.testsupport.ZLinkTestRepeat.RepeatTest;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class EntrySpotActorDispatchTests {
    @RepeatTest(40)
    void sessionBoundCallbackWaitsForActiveHandler() throws Exception {
        bindingWaitsForActorGateOnlyWhenInvokingCallback("bound-first");
    }

    @RepeatTest(40)
    void sessionBoundQueuedBindsDecideAgainstCommittedCurrent() throws Exception {
        var backend = startBackend();
        try (var runtime = startRuntime(backend)) {
            String id = "bound-duplicate-actor";
            runtime.actorManager()
                    .create(id, "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
            var actor = (BoundDuplicateCallbackProbeActor) actors.localActor(id).orElseThrow();
            var ref = actors.currentRef(actor);
            var initial = backend.node.canonicalBoundSessionRoute.orElseThrow();
            var first =
                    new ZLinkInternalSpotNode.BoundSessionRoute(
                            initial.sessionOwnerNodeRid(), initial.sessionOwnerNodeGeneration(),
                            initial.sessionOwnerId(), initial.sessionOwnerLeaseGeneration(),
                            RoutingId.from("first-session"), initial.bindingGeneration() + 1);
            var second =
                    new ZLinkInternalSpotNode.BoundSessionRoute(
                            initial.sessionOwnerNodeRid(), initial.sessionOwnerNodeGeneration(),
                            initial.sessionOwnerId(), initial.sessionOwnerLeaseGeneration(),
                            RoutingId.from("second-session"), initial.bindingGeneration() + 2);
            java.util.function.Function<
                            ZLinkInternalSpotNode.BoundSessionRoute, CompletionStage<Boolean>>
                    bind =
                            incoming -> {
                                var identity = incoming.sessionBindingIdentity();
                                var sessionRid = incoming.sessionRid();
                                java.util.function.Function<
                                                ZLinkInternalSpotNode
                                                        .RemoteSessionBindingTransition,
                                                CompletionStage<Boolean>>
                                        decide =
                                                selected -> {
                                                    var decision =
                                                            selected.decideDuplicateBind(
                                                                    identity,
                                                                    sessionRid,
                                                                    () -> {},
                                                                    () -> false);
                                                    return decision.thenCompose(
                                                            rejection -> {
                                                                if (rejection.isPresent()) {
                                                                    return CompletableFuture
                                                                            .completedFuture(false);
                                                                }
                                                                return selected.commit(
                                                                        () -> {
                                                                            backend.node
                                                                                            .canonicalBoundSessionRoute =
                                                                                    Optional.of(
                                                                                            incoming);
                                                                            return CompletableFuture
                                                                                    .completedFuture(
                                                                                            true);
                                                                        });
                                                            });
                                                };
                                return actors.applyRemoteSessionBindingAsync(
                                        backend.node,
                                        ref,
                                        applied ->
                                                applied.acceptBinding(
                                                        identity, sessionRid, decide));
                            };
            var firstBind = bind.apply(first).toCompletableFuture();
            CompletableFuture<Boolean> secondBind;
            try {
                actor.firstDecisionEntered.get(5, TimeUnit.SECONDS);
                secondBind = bind.apply(second).toCompletableFuture();
                assertFalse(firstBind.isDone());
                assertFalse(secondBind.isDone());
                assertEquals(List.of(initial.sessionBindingIdentity()), actor.decidedCurrent);
            } finally {
                actor.releaseFirstDecision.complete(Optional.empty());
            }
            assertTrue(firstBind.get(5, TimeUnit.SECONDS));
            assertFalse(secondBind.get(5, TimeUnit.SECONDS));
            assertEquals(
                    List.of(initial.sessionBindingIdentity(), first.sessionBindingIdentity()),
                    actor.decidedCurrent);
            assertEquals(Optional.of(first), backend.node.canonicalBoundSessionRoute);
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {"none", "first", "same", "different", "bound-same", "bound-different"})
    void bindingWaitsForActorGateOnlyWhenInvokingCallback(String scenario) throws Exception {
        var backend = startBackend();
        try (var runtime = startRuntime(backend)) {
            String id =
                    scenario.startsWith("bound-")
                            ? "bound-actor"
                            : scenario.equals("none") ? "actor-a" : "callback-actor";
            runtime.actorManager()
                    .create(id, "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var actors = ZLinkFrameworkRuntimeTestAccess.actors(runtime);
            var actor = (ProbeActor) actors.localActor(id).orElseThrow();
            var ref = actors.currentRef(actor);
            var current = backend.node.canonicalBoundSessionRoute.orElseThrow();
            var incoming =
                    new ZLinkInternalSpotNode.BoundSessionRoute(
                            current.sessionOwnerNodeRid(),
                            current.sessionOwnerNodeGeneration(),
                            current.sessionOwnerId(),
                            current.sessionOwnerLeaseGeneration(),
                            scenario.endsWith("same")
                                    ? current.sessionRid()
                                    : RoutingId.from("incoming-session"),
                            scenario.endsWith("same")
                                    ? current.bindingGeneration()
                                    : current.bindingGeneration() + 1);
            if (scenario.endsWith("first"))
                backend.node.canonicalBoundSessionRoute = Optional.empty();
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var lane =
                    actors.actorRelocationLaneAsync(id)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
            var handler =
                    lane.enqueue(
                            () -> {
                                entered.complete(null);
                                return release;
                            },
                            null);
            entered.get(5, TimeUnit.SECONDS);
            var binding =
                    actors.applyRemoteSessionBindingAsync(
                                    backend.node,
                                    ref,
                                    applied ->
                                            applied.acceptBinding(
                                                    incoming.sessionBindingIdentity(),
                                                    incoming.sessionRid(),
                                                    selected ->
                                                            selected.decideDuplicateBind(
                                                                            incoming
                                                                                    .sessionBindingIdentity(),
                                                                            incoming.sessionRid(),
                                                                            () -> {},
                                                                            () -> false)
                                                                    .thenCompose(
                                                                            rejection -> {
                                                                                assertTrue(
                                                                                        rejection
                                                                                                .isEmpty());
                                                                                return selected
                                                                                        .commit(
                                                                                                () -> {
                                                                                                    backend.node
                                                                                                                    .canonicalBoundSessionRoute =
                                                                                                            Optional
                                                                                                                    .of(
                                                                                                                            incoming);
                                                                                                    return CompletableFuture
                                                                                                            .completedFuture(
                                                                                                                    true);
                                                                                                });
                                                                            })))
                            .toCompletableFuture();
            actors.activeActorIds();
            try {
                if (scenario.equals("different") || scenario.startsWith("bound-")) {
                    assertFalse(binding.isDone());
                    if (actor instanceof CallbackProbeActor callbackActor)
                        assertEquals(0, callbackActor.duplicateCallbacks.get());
                    assertEquals(
                            scenario.endsWith("first") ? Optional.empty() : Optional.of(current),
                            backend.node.canonicalBoundSessionRoute);
                } else {
                    assertTrue(binding.get(5, TimeUnit.SECONDS));
                    assertFalse(handler.toCompletableFuture().isDone());
                    assertEquals(Optional.of(incoming), backend.node.canonicalBoundSessionRoute);
                    if (actor instanceof CallbackProbeActor callbackActor)
                        assertEquals(0, callbackActor.duplicateCallbacks.get());
                }
            } finally {
                release.complete(null);
                handler.toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
            assertTrue(binding.get(5, TimeUnit.SECONDS));
            if (scenario.equals("different"))
                assertEquals(1, ((CallbackProbeActor) actor).duplicateCallbacks.get());
            assertEquals(Optional.of(incoming), backend.node.canonicalBoundSessionRoute);
        }
    }

    private static final int NO_BIND = 1;
    private static final ZLinkJsonMessageSerializer SERIALIZER = new ZLinkJsonMessageSerializer();
    private static final ZLinkMessageSerializer PROTOBUF_SERIALIZER = new ProbeProtobufSerializer();

    static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            disconnectRequests() {
        return java.util.stream.Stream.of(
                        "unbound",
                        "current",
                        "owner",
                        "lifecycle",
                        "binding",
                        "malformed",
                        "empty",
                        "callback-error",
                        "callback-protocol")
                .flatMap(
                        scenario ->
                                java.util.stream.Stream.of(0, NO_BIND)
                                        .map(
                                                flags ->
                                                        org.junit.jupiter.params.provider.Arguments
                                                                .of(scenario, flags)));
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(ints = {0, NO_BIND})
    void malformedDisconnectRequestLogsWarningAtDefaultDiagnostics(int replyFlags)
            throws Exception {
        var logger =
                java.util.logging.Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        LinkedBlockingQueue<java.util.logging.LogRecord> records = new LinkedBlockingQueue<>();
        var handler =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getMessage().contains("reason=invalid_frame")
                                && record.getMessage()
                                        .contains(
                                                systems.zlink.framework.runtime.actors
                                                        .ZLinkActorSpotRoutePackets
                                                        .SESSION_DISCONNECTED_PACKET_NAME)) {
                            records.add(record);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(handler);
        try {
            disconnectRequestRepliesAfterCallbackOrDiscard("malformed", replyFlags);
            var record = records.poll(5, TimeUnit.SECONDS);
            assertTrue(record != null, "malformed disconnect must produce a dispatch error log");
            assertEquals(java.util.logging.Level.WARNING, record.getLevel());
            assertTrue(records.isEmpty(), "one discarded notification must produce one error log");
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(handler);
        }
    }

    @ParameterizedTest
    @MethodSource("disconnectRequests")
    void disconnectRequestRepliesAfterCallbackOrDiscard(String scenario, int replyFlags)
            throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            var actor = (ProbeActor) actors.localActor("actor-a").orElseThrow();
            if (!scenario.equals("unbound")) {
                backend.node.canonicalBoundSessionRoute =
                        Optional.of(
                                new ZLinkInternalSpotNode.BoundSessionRoute(
                                        RoutingId.from("binding-owner"),
                                        -1L,
                                        "binding-owner-host",
                                        1L,
                                        RoutingId.from("bound-session"),
                                        7L));
                backend.node.announceSessionBinding(actors.currentRef(actor));
                assertEquals(7L, actors.boundSessionRoute(actor).orElseThrow().bindingGeneration());
            }
            byte[] identity =
                    new systems.zlink.framework.runtime.actors.ZLinkSessionDisconnected(
                                    RoutingId.from(
                                            scenario.equals("owner")
                                                    ? "other-owner"
                                                    : "binding-owner"),
                                    scenario.equals("lifecycle") ? 2L : -1L,
                                    scenario.equals("binding") ? 8L : 7L)
                            .encode();
            if (scenario.equals("malformed")) identity = new byte[] {1};
            if (scenario.equals("empty")) identity = new byte[0];
            var parts =
                    actorRequestParts(
                            "actor-a",
                            systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets
                                    .SESSION_DISCONNECTED_PACKET_NAME,
                            "unused",
                            42,
                            replyFlags);
            parts.get(1).close();
            var body =
                    new ZLinkBackendActorReceived(
                            parts.get(0).actor(),
                            RoutingId.from("source-node"),
                            RoutingId.from("source-session"),
                            Optional.empty(),
                            0,
                            0,
                            Message.from(identity),
                            false);
            boolean callback =
                    scenario.equals("unbound")
                            || scenario.equals("current")
                            || scenario.startsWith("callback-");
            var replies =
                    replyFlags == NO_BIND
                            ? backend.node.noBindReplies
                            : backend.node.boundSessionReplies;
            try {
                backend.entrySpot.raiseActorReadable(List.of(parts.get(0), body));
                if (callback) {
                    actor.disconnectEntered.get(5, TimeUnit.SECONDS);
                    assertTrue(replies.isEmpty(), "reply must wait for callback terminal");
                    if (scenario.equals("callback-error"))
                        actor.disconnectTerminal.completeExceptionally(
                                new IllegalStateException("disconnect callback failure"));
                    else if (scenario.equals("callback-protocol"))
                        actor.disconnectTerminal.completeExceptionally(
                                new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                        "callback protocol failure"));
                    else actor.disconnectTerminal.complete(null);
                }
                ReplyRecord reply = awaitSingle(replies);
                DecodedFrame frame = decodeFrame(reply.parts().getFirst());
                assertEquals(
                        scenario.startsWith("callback-")
                                ? ZLinkStreamMessageKind.ERROR
                                : ZLinkStreamMessageKind.RESPONSE,
                        frame.header().kind());
                assertEquals(Optional.of(1L), frame.header().requestSequence());
                if (replyFlags == NO_BIND) {
                    assertEquals(42, reply.requestId());
                    assertEquals(RoutingId.from("source-node"), reply.sourceNodeRid());
                    assertEquals(RoutingId.from("source-session"), reply.sourceSessionRid());
                }
                if (!scenario.startsWith("callback-")) {
                    assertEquals(ZLinkStreamCodec.RAW, frame.header().codec());
                    assertEquals(0, frame.body().length);
                } else {
                    var error =
                            systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload
                                    .decode(frame.body());
                    if (scenario.equals("callback-error")) {
                        assertEquals("internal_failure", error.code());
                        assertEquals("The request failed.", error.message());
                    } else {
                        assertEquals("protocol_error", error.code());
                        assertEquals("callback protocol failure", error.message());
                    }
                }
                assertEquals(callback ? 1 : 0, actor.disconnectCallbacks.get());
                assertTrue(
                        (replyFlags == NO_BIND
                                        ? backend.node.boundSessionReplies
                                        : backend.node.noBindReplies)
                                .isEmpty());
            } finally {
                actor.disconnectTerminal.complete(null);
                replies.forEach(reply -> reply.parts().forEach(Message::close));
            }
            ZLinkTelemetryTestFence.awaitIdle();
        }
    }

    @Test
    void spotShutdownFromSerialTurnReturnsWithoutBlockingOnInfrastructure() throws Exception {
        TestBackend backend = startBackend();
        systems.zlink.framework.execution.ZLinkSerialExecutionQueue serial =
                new systems.zlink.framework.execution.ZLinkSerialExecutionQueue();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            AtomicReference<CompletionStage<Void>> closing = new AtomicReference<>();
            serial.enqueue(
                            () -> {
                                assertTrue(
                                        systems.zlink.framework.runtime.internal.handlers
                                                        .ZLinkSuspendInvocationContext
                                                        .currentSerialExecutionTurn()
                                                != null);
                                closing.set(
                                        (systems.zlink.framework.runtime.host
                                                        .ZLinkFrameworkRuntimeTestAccess.spots(
                                                        runtime))
                                                .closeAsync());
                                return CompletableFuture.completedFuture(null);
                            },
                            null)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            closing.get().toCompletableFuture().get(3, TimeUnit.SECONDS);
        } finally {
            serial.close();
        }
    }

    @Test
    void entrySpotActorDispatchNoBindRequestRepliesViaNoBindAndDoesNotBindSession()
            throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts(
                            "actor-a",
                            "request",
                            "ok",
                            42,
                            NO_BIND,
                            EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED),
                            Map.of("trace-id", "trace-1")));

            ReplyRecord reply = awaitSingle(backend.node.noBindReplies);
            assertEquals("actor-a", reply.actor().actorId());
            assertEquals(RoutingId.from("source-node"), reply.sourceNodeRid());
            assertEquals(RoutingId.from("source-session"), reply.sourceSessionRid());
            assertEquals(42, reply.requestId());
            assertEquals(NO_BIND, reply.flags());
            assertTrue(backend.node.boundSessionReplies.isEmpty());
            assertEquals(0, backend.node.remoteSessionBinds.size());

            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.RESPONSE, frame.header().kind());
            assertEquals("", frame.header().packetName());
            assertEquals(ZLinkStreamCodec.JSON, frame.header().codec());
            assertEquals(Map.of(), frame.header().metadata());
            assertFalse(frame.header().flags().contains(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED));
            assertEquals("ok:actor-a", deserializeReply(frame).value());
        }
    }

    @Test
    void consecutiveProtobufActorRequestsEachProduceOneDecodableReply() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend, true)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts(
                            "actor-a",
                            "request",
                            "first",
                            51,
                            NO_BIND,
                            ZLinkStreamCodec.PROTOBUF,
                            PROTOBUF_SERIALIZER));
            ReplyRecord first = awaitReplyCount(backend.node.noBindReplies, 1).getFirst();
            DecodedFrame firstFrame = decodeFrame(first.parts().getFirst());
            assertEquals(ZLinkStreamMessageKind.RESPONSE, firstFrame.header().kind());
            assertEquals(ZLinkStreamCodec.PROTOBUF, firstFrame.header().codec());
            assertEquals(
                    new ProbeReply("first:actor-a:application/x-protobuf"),
                    PROTOBUF_SERIALIZER.deserialize(
                            ZLinkEncodedPayload.from(firstFrame.body()), ProbeReply.class));

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts(
                            "actor-a",
                            "request",
                            "second",
                            52,
                            NO_BIND,
                            ZLinkStreamCodec.PROTOBUF,
                            PROTOBUF_SERIALIZER));
            List<ReplyRecord> replies = awaitReplyCount(backend.node.noBindReplies, 2);
            DecodedFrame secondFrame = decodeFrame(replies.get(1).parts().getFirst());
            assertEquals(ZLinkStreamMessageKind.RESPONSE, secondFrame.header().kind());
            assertEquals(ZLinkStreamCodec.PROTOBUF, secondFrame.header().codec());
            assertEquals(
                    new ProbeReply("second:actor-a:application/x-protobuf"),
                    PROTOBUF_SERIALIZER.deserialize(
                            ZLinkEncodedPayload.from(secondFrame.body()), ProbeReply.class));
            Thread.sleep(25);
            assertEquals(2, backend.node.noBindReplies.size());
        }
    }

    @Test
    void messageFollowRelayKeepsTheOriginalOperationExactlyOnceAtTheTarget() throws Exception {
        TestBackend backend = startBackend();
        ZLinkActorRuntime sourceRuntime = messageFollowSourceRuntime();
        try (ZLinkFrameworkRuntime targetRuntime = startRuntime(backend)) {
            ZLinkActorRuntime targetActors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            targetRuntime);
            targetRuntime
                    .actorManager()
                    .create("follow-send-actor", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            targetRuntime
                    .actorManager()
                    .create("follow-request-actor", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            ProbeActor targetSendActor =
                    (ProbeActor) targetActors.localActor("follow-send-actor").orElseThrow();
            ProbeActor targetRequestActor =
                    (ProbeActor) targetActors.localActor("follow-request-actor").orElseThrow();
            ZLinkActor sourceSendActor =
                    sourceRuntime
                            .getOrCreateLocalActor("follow-send-actor", ProbeActor.class)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .orElseThrow();
            ZLinkActor sourceRequestActor =
                    sourceRuntime
                            .getOrCreateLocalActor("follow-request-actor", ProbeActor.class)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS)
                            .orElseThrow();

            sourceRuntime.setRoutedTransport(
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.channels(
                            targetRuntime),
                    () -> "message-follow-source-spot");
            retainMessageFollow(
                    sourceRuntime,
                    sourceSendActor,
                    targetActors.currentRef(targetSendActor),
                    "entry",
                    backend.entrySpot.spotId());
            retainMessageFollow(
                    sourceRuntime,
                    sourceRequestActor,
                    targetActors.currentRef(targetRequestActor),
                    "entry",
                    backend.entrySpot.spotId());
            sourceRuntime.setMessageFollowNoticeSender(
                    (target, notice) -> CompletableFuture.completedFuture(null));

            AtomicInteger generationFailures = new AtomicInteger();
            AtomicReference<Throwable> generationFailure = new AtomicReference<>();
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            new ZLinkBackendActorRef(
                                    sourceRuntime.currentRef(sourceSendActor).nodeRid(),
                                    "follow-send-actor",
                                    sourceRuntime.currentRef(sourceSendActor).generation() + 1),
                            false,
                            0,
                            100,
                            200,
                            "follow-send",
                            SERIALIZER.serialize(new ProbeRequest("generation")).bytes(),
                            fixtureRecord(new byte[] {1}),
                            new AtomicInteger(),
                            generationFailures,
                            generationFailure));
            assertEquals(1, generationFailures.get());
            assertEquals(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    assertInstanceOf(ZLinkFrameworkException.class, generationFailure.get())
                            .kind());

            byte[] sendPayload = SERIALIZER.serialize(new ProbeRequest("follow-send")).bytes();
            var sendRecord =
                    acceptedActorRecord(
                            "follow-send-actor", false, 0, 101, 201, "follow-send", sendPayload);
            AtomicInteger sendFailures = new AtomicInteger();
            AtomicReference<Throwable> sendFailure = new AtomicReference<>();
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceSendActor),
                            false,
                            0,
                            101,
                            201,
                            "follow-send",
                            sendPayload,
                            sendRecord,
                            new AtomicInteger(),
                            sendFailures,
                            sendFailure));
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceSendActor),
                            false,
                            0,
                            101,
                            201,
                            "follow-send",
                            sendPayload,
                            sendRecord,
                            new AtomicInteger(),
                            sendFailures,
                            sendFailure));
            byte[] requestPayload =
                    SERIALIZER.serialize(new ProbeRequest("follow-request")).bytes();
            var requestRecord =
                    acceptedActorRecord(
                            "follow-request-actor", true, 77, 102, 202, "request", requestPayload);
            AtomicInteger requestReplies = new AtomicInteger();
            AtomicInteger requestFailures = new AtomicInteger();
            AtomicReference<Throwable> requestFailure = new AtomicReference<>();
            AtomicInteger staleFenceReplies = new AtomicInteger();
            AtomicInteger staleFenceFailures = new AtomicInteger();
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceRequestActor),
                            true,
                            77,
                            102,
                            202,
                            4,
                            "request",
                            requestPayload,
                            requestRecord,
                            staleFenceReplies,
                            staleFenceFailures,
                            new AtomicReference<>()));
            assertEquals(0, staleFenceReplies.get());
            assertEquals(1, staleFenceFailures.get());
            assertEquals(0, targetRequestActor.handled());
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceRequestActor),
                            true,
                            77,
                            102,
                            202,
                            "request",
                            requestPayload,
                            requestRecord,
                            requestReplies,
                            requestFailures,
                            requestFailure));
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceRequestActor),
                            true,
                            77,
                            102,
                            202,
                            "request",
                            requestPayload,
                            requestRecord,
                            requestReplies,
                            requestFailures,
                            requestFailure));
            awaitHandled(targetRequestActor, 1, requestFailure);
            awaitCount(requestReplies, 1);
            assertEquals(0, requestFailures.get());
            awaitHandled(targetSendActor, 1, sendFailure);

            sourceRuntime.setMessageFollowNoticeSender(null);
            var noNoticeRecord =
                    acceptedActorRecord(
                            "follow-send-actor", false, 0, 103, 203, "follow-send", sendPayload);
            AtomicInteger noNoticeFailures = new AtomicInteger();
            AtomicReference<Throwable> noNoticeFailure = new AtomicReference<>();
            assertTrue(
                    relayMessageFollow(
                            sourceRuntime,
                            sourceRuntime.currentRef(sourceSendActor),
                            false,
                            0,
                            103,
                            203,
                            "follow-send",
                            sendPayload,
                            noNoticeRecord,
                            new AtomicInteger(),
                            noNoticeFailures,
                            noNoticeFailure));
            awaitHandled(targetSendActor, 2, noNoticeFailure);
            assertEquals(0, noNoticeFailures.get());
        } finally {
            sourceRuntime.close();
        }
    }

    @Test
    void entrySpotActorDispatchBoundRequestUsesTheRegisteredSession() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            var actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            backend.node.announceSessionBinding(
                    actors.currentRef(actors.localActor("actor-a").orElseThrow()));

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("actor-a", "request", "bound", 0, 0));

            ReplyRecord reply = awaitSingle(backend.node.boundSessionReplies);
            assertEquals("actor-a", reply.actor().actorId());
            assertTrue(backend.node.noBindReplies.isEmpty());
            assertEquals(1, backend.node.remoteSessionBinds.size());

            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.RESPONSE, frame.header().kind());
            assertEquals("", frame.header().packetName());
            assertEquals(ZLinkStreamCodec.JSON, frame.header().codec());
            assertEquals("bound:actor-a", deserializeReply(frame).value());
        }
    }

    @Test
    void boundRequestKeepsTheSessionOwnerBindingGenerationFromTheRuntimePort() throws Exception {
        TestBackend backend = startBackend();
        long sessionOwnerBindingGeneration = 4_325_711_503_797_842_283L;
        backend.node.canonicalBoundSessionRoute =
                Optional.of(
                        new ZLinkInternalSpotNode.BoundSessionRoute(
                                RoutingId.from("source-node"),
                                17,
                                "source-owner",
                                1,
                                RoutingId.from("source-session"),
                                sessionOwnerBindingGeneration));
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            var actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            backend.node.announceSessionBinding(
                    actors.currentRef(actors.localActor("actor-a").orElseThrow()));

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("actor-a", "request", "bound", 0, 0));
            awaitSingle(backend.node.boundSessionReplies);

            ZLinkActor actor = actors.localActor("actor-a").orElseThrow();
            assertEquals(
                    sessionOwnerBindingGeneration,
                    actors.boundSessionRoute(actor).orElseThrow().bindingGeneration(),
                    "the Actor relocation fence must retain the generation "
                            + "accepted by the Session owner runtime port");
        }
    }

    @Test
    void entrySpotActorDispatchNoBindHandlerExceptionRepliesNoBindError() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("actor-a", "throw", "boom", 43, NO_BIND));

            ReplyRecord reply = awaitSingle(backend.node.noBindReplies);
            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.ERROR, frame.header().kind());
            var error =
                    systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload.decode(
                            frame.body());
            assertEquals("internal_failure", error.code());
            assertEquals("The request failed.", error.message());
            assertTrue(backend.node.boundSessionReplies.isEmpty());
            assertEquals(0, backend.node.remoteSessionBinds.size());
        }
    }

    //  Spec 04-actor-model §8.1: a one-way failure that ends in the
    //  observability record leaves the Actor usable. The record says the
    //  failure was dropped, so the Actor's next call must not inherit it.
    @Test
    void aDroppedOneWayHandlerExceptionLeavesTheActorUsable() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-poison", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            backend.entrySpot.raiseActorReadable(
                    actorSendParts("actor-poison", "throw-send", "boom"));

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("actor-poison", "request", "after-drop", 71, NO_BIND));

            ReplyRecord reply = awaitSingle(backend.node.noBindReplies);
            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.RESPONSE, frame.header().kind());
            assertTrue(backend.node.boundSessionReplies.isEmpty());
        }
    }

    @Test
    void entrySpotActorDispatchNoBindMissingHandlerRepliesNoBindError() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("actor-a", "missing-handler", "value", 44, NO_BIND));

            ReplyRecord reply = awaitSingle(backend.node.noBindReplies);
            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.ERROR, frame.header().kind());
            assertTrue(
                    new String(frame.body(), StandardCharsets.UTF_8)
                            .contains("No SPOT actor request handler is registered"));
            assertEquals(44, reply.requestId());
            assertEquals(NO_BIND, reply.flags());
            assertTrue(backend.node.boundSessionReplies.isEmpty());
            assertEquals(0, backend.node.remoteSessionBinds.size());
        }
    }

    @Test
    void entrySpotActorDispatchNoBindMissingActorRepliesNoBindError() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            backend.entrySpot.raiseActorReadable(
                    actorRequestParts("missing", "request", "missing", 44, NO_BIND));

            ReplyRecord reply = awaitSingle(backend.node.noBindReplies);
            DecodedFrame frame = decodeFrame(reply.parts().get(0));
            assertEquals(ZLinkStreamMessageKind.ERROR, frame.header().kind());
            assertTrue(
                    new String(frame.body(), StandardCharsets.UTF_8)
                            .contains("not registered locally"));
            assertTrue(backend.node.boundSessionReplies.isEmpty());
            assertEquals(0, backend.node.remoteSessionBinds.size());
        }
    }

    @ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(
            strings = {
                "follow-send",
                systems.zlink.framework.runtime.actors.ZLinkActorSpotRoutePackets
                        .SESSION_DISCONNECTED_PACKET_NAME
            })
    void entrySpotActorSendMissingActorRecordsStaleTarget(String packetName) throws Exception {
        TestBackend backend = startBackend();
        LinkedBlockingQueue<Map<String, String>> drops = new LinkedBlockingQueue<>();
        var logger =
                java.util.logging.Logger.getLogger(
                        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.class
                                .getName());
        LinkedBlockingQueue<String> errors = new LinkedBlockingQueue<>();
        var observer =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        String line = record.getMessage();
                        if (line.contains(" event_id=zlink.dispatch_error ")
                                && line.contains(" actor=missing ")
                                && line.contains(" packet=" + packetName + " ")) {
                            errors.add(line);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try (var metrics =
                        ZLinkRuntimeMetrics.install(
                                new ZLinkRuntimeMetrics.Sink() {
                                    @Override
                                    public void increment(String name, Map<String, String> tags) {
                                        if (name.equals("zlink.mesh_node.messages.dropped")) {
                                            drops.add(tags);
                                        }
                                    }
                                });
                ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            backend.entrySpot.raiseActorReadable(actorSendParts("missing", packetName, "missing"));

            String diagnostic = errors.poll(5, TimeUnit.SECONDS);
            assertTrue(diagnostic != null, "missing Actor must produce a dispatch error");
            assertTrue(diagnostic.contains(" surface=actor "), diagnostic);
            assertTrue(diagnostic.contains(" kind=send "), diagnostic);
            assertTrue(diagnostic.contains(" reason=stale_target "), diagnostic);
            assertTrue(diagnostic.contains(" action=drop"), diagnostic);
            assertEquals(
                    Map.of(
                            "mesh_name", "entry",
                            "surface", "actor",
                            "message_kind", "send",
                            "reason", "stale_target"),
                    drops.poll(5, TimeUnit.SECONDS));
            assertTrue(errors.isEmpty(), "one absent target must produce one dispatch error");
            assertTrue(drops.isEmpty(), "one absent target must produce one drop metric");
        } finally {
            logger.removeHandler(observer);
            observer.close();
        }
    }

    @Test
    void entrySpotActorSendDecodeFailureRecordsOneWayDropAtDefaultDiagnostics() throws Exception {
        TestBackend backend = startBackend();
        LinkedBlockingQueue<Map<String, String>> drops = new LinkedBlockingQueue<>();
        try (var metrics =
                        ZLinkRuntimeMetrics.install(
                                new ZLinkRuntimeMetrics.Sink() {
                                    @Override
                                    public void increment(String name, Map<String, String> tags) {
                                        if (name.equals("zlink.mesh_node.messages.dropped")) {
                                            drops.add(tags);
                                        }
                                    }
                                });
                ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            backend.entrySpot.raiseActorReadable(
                    actorSendParts("actor-a", "follow-send", "not-json"));

            assertEquals(
                    Map.of(
                            "mesh_name", "entry",
                            "surface", "actor",
                            "message_kind", "send",
                            "reason", "decode_error"),
                    drops.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void entrySpotRouteSendMissingHandlerRecordsOneWayDropAtDefaultDiagnostics() throws Exception {
        TestBackend backend = startBackend();
        LinkedBlockingQueue<Map<String, String>> drops = new LinkedBlockingQueue<>();
        try (var metrics =
                        ZLinkRuntimeMetrics.install(
                                new ZLinkRuntimeMetrics.Sink() {
                                    @Override
                                    public void increment(String name, Map<String, String> tags) {
                                        if (name.equals("zlink.mesh_node.messages.dropped")) {
                                            drops.add(tags);
                                        }
                                    }
                                });
                ZLinkFrameworkRuntime runtime = startRuntime(backend);
                Message packetName =
                        ZLinkChannelEnvelope.encodeHeader(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_COMMAND,
                                        "",
                                        "missing-route-handler",
                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                        null,
                                        Map.of(),
                                        null));
                Message payload = Message.from("body")) {
            backend.entrySpot
                    .sendToSpot(
                            RoutingId.from("entry-node"),
                            backend.entrySpot.spotId(),
                            1,
                            1,
                            List.of(packetName, payload))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            assertEquals(
                    Map.of(
                            "mesh_name", "entry",
                            "surface", "spot",
                            "message_kind", "send",
                            "reason", "no_handler"),
                    drops.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void entrySpotRouteSendDecodeFailureRecordsOneWayDropAtDefaultDiagnostics() throws Exception {
        TestBackend backend = startBackend();
        LinkedBlockingQueue<Map<String, String>> drops = new LinkedBlockingQueue<>();
        try (var metrics =
                        ZLinkRuntimeMetrics.install(
                                new ZLinkRuntimeMetrics.Sink() {
                                    @Override
                                    public void increment(String name, Map<String, String> tags) {
                                        if (name.equals("zlink.mesh_node.messages.dropped")) {
                                            drops.add(tags);
                                        }
                                    }
                                });
                ZLinkFrameworkRuntime runtime = startRuntime(backend);
                Message packetName =
                        ZLinkChannelEnvelope.encodeHeader(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_COMMAND,
                                        "",
                                        "ProbeRequest",
                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                        null,
                                        Map.of(),
                                        null));
                Message payload = Message.from("not-json")) {
            backend.entrySpot
                    .sendToSpot(
                            RoutingId.from("entry-node"),
                            backend.entrySpot.spotId(),
                            1,
                            1,
                            List.of(packetName, payload))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            assertEquals(
                    Map.of(
                            "mesh_name", "entry",
                            "surface", "spot",
                            "message_kind", "send",
                            "reason", "decode_error"),
                    drops.poll(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void postCutActorArrivalIsReRoutedThroughTheRelocationForwardExactlyOnce() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkActorRuntime actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            ProbeActor actor = (ProbeActor) actors.localActor("actor-a").orElseThrow();
            awaitActorCreationTurn(actors);

            //  Take the Actor queue past its relocation cut: from here every
            //  admission is rejected with RelocatedOwnerException, which is the
            //  exact post-cut window the ingress used to swallow.
            var seal =
                    ZLinkSpotCloseCallAccess.trySealRelocation(
                                    actors.actorRelocationLaneAsync("actor-a")
                                            .toCompletableFuture()
                                            .join(),
                                    null)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var commit =
                    actors.retainActorRelocationCommitAsync("actor-a", seal)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var cut = commit.cut().toCompletableFuture().join();
            while (!commit.tryEstablishAndFinishCapture(cut).toCompletableFuture().join()) {
                cut = commit.cut().toCompletableFuture().join();
            }

            AtomicInteger redirects = new AtomicInteger();
            List<String> forwarded = new CopyOnWriteArrayList<>();
            backend.entrySpot.raiseActorReadable(
                    postCutSendParts(
                            "actor-a",
                            "follow-send",
                            "post-cut",
                            (headerFrame, payloadFrame) -> {
                                forwarded.add(payloadFrame.toUtf8String());
                                redirects.incrementAndGet();
                                return true;
                            }));

            awaitCount(redirects, 1);
            assertEquals(1, forwarded.size());
            Thread.sleep(100);
            assertEquals(
                    1,
                    redirects.get(),
                    "the post-cut arrival must reach the relocation forward once");
            assertEquals(0, actor.handled(), "the relocated source must not run the post-cut turn");
        }
    }

    @Test
    void postCutActorArrivalWithoutForwardKeepsTheStaleTerminal() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkActorRuntime actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            ProbeActor actor = (ProbeActor) actors.localActor("actor-a").orElseThrow();
            awaitActorCreationTurn(actors);

            var seal =
                    ZLinkSpotCloseCallAccess.trySealRelocation(
                                    actors.actorRelocationLaneAsync("actor-a")
                                            .toCompletableFuture()
                                            .join(),
                                    null)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var commit =
                    actors.retainActorRelocationCommitAsync("actor-a", seal)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var cut = commit.cut().toCompletableFuture().join();
            while (!commit.tryEstablishAndFinishCapture(cut).toCompletableFuture().join()) {
                cut = commit.cut().toCompletableFuture().join();
            }

            AtomicInteger redirects = new AtomicInteger();
            backend.entrySpot.raiseActorReadable(
                    postCutSendParts(
                            "actor-a",
                            "follow-send",
                            "post-cut",
                            (headerFrame, payloadFrame) -> {
                                redirects.incrementAndGet();
                                return false;
                            }));

            awaitCount(redirects, 1);
            Thread.sleep(100);
            assertEquals(1, redirects.get());
            assertEquals(
                    0, actor.handled(), "a refused forward must not replay the turn on the source");
        }
    }

    @Test
    void postCutMultipartActorArrivalIsNotRedirectedAndIsNotReplayed() throws Exception {
        TestBackend backend = startBackend();
        try (ZLinkFrameworkRuntime runtime = startRuntime(backend)) {
            runtime.actorManager()
                    .create("actor-a", "probe")
                    .submit()
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            ZLinkActorRuntime actors =
                    systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess.actors(
                            runtime);
            ProbeActor actor = (ProbeActor) actors.localActor("actor-a").orElseThrow();
            awaitActorCreationTurn(actors);

            var seal =
                    ZLinkSpotCloseCallAccess.trySealRelocation(
                                    actors.actorRelocationLaneAsync("actor-a")
                                            .toCompletableFuture()
                                            .join(),
                                    null)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var commit =
                    actors.retainActorRelocationCommitAsync("actor-a", seal)
                            .toCompletableFuture()
                            .join()
                            .orElseThrow();
            var cut = commit.cut().toCompletableFuture().join();
            while (!commit.tryEstablishAndFinishCapture(cut).toCompletableFuture().join()) {
                cut = commit.cut().toCompletableFuture().join();
            }

            //  The mesh ingress installs no re-route hook for a shape the
            //  relocation forward cannot re-encode frame for frame, so the
            //  rejection has to stay the terminal instead of being truncated.
            List<ZLinkBackendActorReceived> parts =
                    new ArrayList<>(
                            postCutSendParts("actor-a", "follow-send", "post-cut-multipart", null));
            parts.add(
                    new ZLinkBackendActorReceived(
                            new ZLinkBackendActorRef(RoutingId.from("entry-node"), "actor-a", 1),
                            RoutingId.from("source-node"),
                            RoutingId.from("source-session"),
                            Optional.empty(),
                            0,
                            0,
                            Message.from("trailer".getBytes(StandardCharsets.UTF_8)),
                            false));
            backend.entrySpot.raiseActorReadable(List.copyOf(parts));

            Thread.sleep(200);
            assertNull(
                    parts.get(0).relocationRedirect(),
                    "a non-canonical part shape must carry no re-route hook");
            assertEquals(
                    0,
                    actor.handled(),
                    "a relocated source must not replay a post-cut multipart turn");
        }
    }

    private static List<ZLinkBackendActorReceived> postCutSendParts(
            String actorId,
            String packetName,
            String value,
            ZLinkBackendActorReceived.RelocationRedirect redirect) {
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("entry-node"), actorId, 1);
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        byte[] payload = SERIALIZER.serialize(new ProbeRequest(value)).bytes();
        var accepted = acceptedActorRecord(actorId, false, 0, 301, 401, packetName, payload);
        return List.of(
                ZLinkBackendActorReceived.lazyJournal(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(ZLinkStreamHeaderCodec.encode(header)),
                        true,
                        () -> accepted,
                        "application/zlink-framework-json-v1",
                        () -> {},
                        redirect),
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(payload),
                        false));
    }

    private static TestBackend startBackend() {
        TestBackend backend = new TestBackend();
        return backend;
    }

    private static ZLinkFrameworkRuntime startRuntime(TestBackend backend) {
        return startRuntime(backend, false);
    }

    private static ZLinkFrameworkRuntime startRuntime(TestBackend backend, boolean protobuf) {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.setDefaultRequestTimeout(Duration.ofSeconds(1));
        options.addHandlersFromPackageOf(EntrySpotActorDispatchTests.class);
        if (protobuf) {
            options.codecs()
                    .use(
                            codecs -> {
                                codecs.addSerializer(
                                        "application/x-protobuf",
                                        PROTOBUF_SERIALIZER,
                                        type ->
                                                type == ProbeRequest.class
                                                        || type == ProbeReply.class);
                                codecs.addStreamCodec(
                                        "application/x-protobuf", ZLinkStreamCodec.PROTOBUF);
                            });
        }
        var node =
                systems.zlink.framework.runtime.internal.configuration.ZLinkLegacyTopology
                        .addSpotMesh(options, "entry");
        node.setRoutingId(RoutingId.from("entry-node"));
        node.enableRouter("inproc://entry-actor-dispatch");
        node.objects()
                .server()
                .addEntrySpot(ProbeEntrySpot.class)
                .addActorFactory(
                        "probe",
                        ProbeActor.class,
                        ProbeActorFactory.class,
                        factory -> factory.disableRelocation());
        ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options, backend);
        ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime).toCompletableFuture().join();
        return runtime;
    }

    private static ZLinkActorRuntime messageFollowSourceRuntime() {
        RoutingId sourceRid = RoutingId.from("message-follow-source");
        ZLinkInternalSpotNode node =
                (ZLinkInternalSpotNode)
                        Proxy.newProxyInstance(
                                ZLinkInternalSpotNode.class.getClassLoader(),
                                new Class<?>[] {ZLinkInternalSpotNode.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "routingId" -> sourceRid;
                                            case "createActor" -> {
                                                ((Message) arguments[1]).close();
                                                yield new ZLinkBackendActorRef(
                                                        sourceRid, (String) arguments[0], 1);
                                            }
                                            case "actorNodeGeneration" -> 5L;
                                            case "actorAuthorityOwnerGeneration" -> 11L;
                                            case "actorAuthorityOwnerLeaseGeneration" -> 3L;
                                            case "close" -> null;
                                            default -> defaultValue(method.getReturnType());
                                        });
        return new ZLinkActorRuntime(
                node,
                Map.of("probe", ProbeActorFactory.class),
                Map.of(),
                Duration.ofSeconds(1),
                Duration.ofSeconds(5),
                SERIALIZER,
                ZLinkHandlerActivator.reflection(),
                ZLinkStreamCodec.JSON);
    }

    private static void retainMessageFollow(
            ZLinkActorRuntime sourceRuntime,
            ZLinkActor sourceActor,
            ZLinkBackendActorRef targetActorRef,
            String targetMeshName,
            String targetSpotId) {
        var address =
                new SpotTransportAddress(
                        "entry",
                        targetActorRef.nodeRid(),
                        targetSpotId,
                        0,
                        1,
                        11,
                        3,
                        ZLinkSpotKind.ENTRY);
        var targetRoute =
                new ZLinkServiceMessageFollowWireCodec.ActorRoute(
                        targetActorRef.actorId(),
                        targetActorRef.generation(),
                        targetActorRef.nodeRid(),
                        1,
                        11,
                        3);
        ZLinkActorRuntimeTestAccess.retainMessageFollowSource(
                sourceRuntime,
                sourceActor,
                sourceRuntime.currentRef(sourceActor),
                targetActorRef,
                address,
                targetMeshName,
                targetRoute);
    }

    private static WireRecord acceptedActorRecord(
            String actorId,
            boolean request,
            long requestId,
            long operationHigh,
            long operationLow,
            String packetName,
            byte[] payload) {
        RoutingId sourceRid = RoutingId.from("message-follow-source");
        var owner =
                new ZLinkInternalMeshNode.PeerAuthorityFence(
                        sourceRid, 5, "message-follow-owner", 1);
        var operation =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        request,
                        request ? requestId : null,
                        operationHigh,
                        operationLow,
                        0,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(sourceRid, actorId, 1), 5, 11, 3));
        return ZLinkServiceFrozenRecordCodec.encodeActor(
                owner,
                owner,
                operation,
                Map.of(),
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        packetName, "application/zlink-framework-json-v1", payload));
    }

    private static boolean relayMessageFollow(
            ZLinkActorRuntime sourceRuntime,
            ZLinkBackendActorRef sourceActorRef,
            boolean request,
            long requestId,
            long operationHigh,
            long operationLow,
            String packetName,
            byte[] payload,
            WireRecord acceptedJournalRecord,
            AtomicInteger replies,
            AtomicInteger failures,
            AtomicReference<Throwable> lastFailure) {
        return relayMessageFollow(
                sourceRuntime,
                sourceActorRef,
                request,
                requestId,
                operationHigh,
                operationLow,
                3,
                packetName,
                payload,
                acceptedJournalRecord,
                replies,
                failures,
                lastFailure);
    }

    private static boolean relayMessageFollow(
            ZLinkActorRuntime sourceRuntime,
            ZLinkBackendActorRef sourceActorRef,
            boolean request,
            long requestId,
            long operationHigh,
            long operationLow,
            long ownerLeaseGeneration,
            String packetName,
            byte[] payload,
            WireRecord acceptedJournalRecord,
            AtomicInteger replies,
            AtomicInteger failures,
            AtomicReference<Throwable> lastFailure) {
        ZLinkStreamHeader streamHeader =
                new ZLinkStreamHeader(
                        request ? ZLinkStreamMessageKind.REQUEST : ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        request ? Optional.of(requestId) : Optional.empty(),
                        packetName,
                        Map.of());
        var wireHeader =
                new ZLinkServiceM6BWireCodec.ActorMessage(
                        request,
                        request ? requestId : null,
                        operationHigh,
                        operationLow,
                        0,
                        null,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                sourceActorRef, 5, 11, ownerLeaseGeneration));
        List<Message> parts =
                List.of(
                        Message.from(ZLinkStreamHeaderCodec.encode(streamHeader)),
                        Message.from(payload));
        boolean owned =
                sourceRuntime.relayMessageFollow(
                        RoutingId.from("message-follow-client"),
                        7,
                        wireHeader,
                        acceptedJournalRecord,
                        parts,
                        "application/zlink-framework-json-v1",
                        replyParts -> {
                            replies.incrementAndGet();
                            replyParts.forEach(Message::close);
                        },
                        failure -> {
                            failures.incrementAndGet();
                            lastFailure.compareAndSet(null, failure);
                        },
                        () -> {});
        if (!owned) {
            parts.forEach(Message::close);
        }
        return owned;
    }

    private static void awaitHandled(
            ProbeActor actor, int expected, AtomicReference<Throwable> failure) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (actor.handled() != expected
                && failure.get() == null
                && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        if (failure.get() != null) {
            throw new AssertionError("Message Follow relay failed", failure.get());
        }
        assertEquals(expected, actor.handled());
    }

    private static void awaitCount(AtomicInteger count, int expected) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (count.get() != expected && System.nanoTime() < deadline) {
            Thread.sleep(10);
        }
        assertEquals(expected, count.get());
    }

    private static void awaitActorCreationTurn(ZLinkActorRuntime actors) throws Exception {
        actors.awaitDrainBarrier().toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    private static Object defaultValue(Class<?> type) {
        if (!type.isPrimitive()) {
            return null;
        }
        if (type == boolean.class) return false;
        if (type == byte.class) return (byte) 0;
        if (type == short.class) return (short) 0;
        if (type == int.class) return 0;
        if (type == long.class) return 0L;
        if (type == float.class) return 0F;
        if (type == double.class) return 0D;
        if (type == char.class) return '\0';
        return null;
    }

    private static List<ZLinkBackendActorReceived> actorRequestParts(
            String actorId, String packetName, String value, long requestId, int flags) {
        return actorRequestParts(
                actorId,
                packetName,
                value,
                requestId,
                flags,
                EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                Map.of());
    }

    private static List<ZLinkBackendActorReceived> actorRequestParts(
            String actorId,
            String packetName,
            String value,
            long requestId,
            int flags,
            ZLinkStreamCodec codec,
            ZLinkMessageSerializer serializer) {
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("entry-node"), actorId, 1);
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        codec,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.of(requestId),
                        packetName,
                        Map.of());
        return List.of(
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        requestId,
                        flags,
                        Message.from(ZLinkStreamHeaderCodec.encode(header)),
                        true),
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(serializer.serialize(new ProbeRequest(value)).bytes()),
                        false));
    }

    private static List<ZLinkBackendActorReceived> actorRequestParts(
            String actorId,
            String packetName,
            String value,
            long requestId,
            int flags,
            EnumSet<ZLinkStreamHeaderFlag> headerFlags,
            Map<String, String> metadata) {
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("entry-node"), actorId, 1);
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.REQUEST,
                        ZLinkStreamCodec.JSON,
                        headerFlags,
                        Optional.of(1L),
                        packetName,
                        metadata);
        return List.of(
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        requestId,
                        flags,
                        Message.from(ZLinkStreamHeaderCodec.encode(header)),
                        true),
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(SERIALIZER.serialize(new ProbeRequest(value)).bytes()),
                        false));
    }

    private static List<ZLinkBackendActorReceived> actorSendParts(
            String actorId, String packetName, String payload) {
        ZLinkBackendActorRef actorRef =
                new ZLinkBackendActorRef(RoutingId.from("entry-node"), actorId, 1);
        ZLinkStreamHeader header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.JSON,
                        EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                        Optional.empty(),
                        packetName,
                        Map.of());
        return List.of(
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(ZLinkStreamHeaderCodec.encode(header)),
                        true),
                new ZLinkBackendActorReceived(
                        actorRef,
                        RoutingId.from("source-node"),
                        RoutingId.from("source-session"),
                        Optional.empty(),
                        0,
                        0,
                        Message.from(payload.getBytes(StandardCharsets.UTF_8)),
                        false));
    }

    private static ReplyRecord awaitSingle(List<ReplyRecord> replies) throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (replies.size() == 1) {
                return replies.get(0);
            }
            Thread.sleep(10);
        }
        assertEquals(1, replies.size());
        return replies.get(0);
    }

    private static List<ReplyRecord> awaitReplyCount(List<ReplyRecord> replies, int expected)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (System.nanoTime() < deadline) {
            if (replies.size() == expected) {
                return replies;
            }
            Thread.sleep(10);
        }
        assertEquals(expected, replies.size());
        return replies;
    }

    private static DecodedFrame decodeFrame(Message message) {
        ZLinkStreamFrameCodec.DecodedFrame frame =
                ZLinkStreamFrameCodec.tryDecode(message.toByteArray()).orElseThrow();
        return new DecodedFrame(ZLinkStreamHeaderCodec.decodeOrPlain(frame.header()), frame.body());
    }

    private static ProbeReply deserializeReply(DecodedFrame frame) {
        return SERIALIZER.deserialize(ZLinkEncodedPayload.from(frame.body()), ProbeReply.class);
    }

    public static final class ProbeEntrySpot implements ZLinkEntrySpot<ZLinkActor> {
        private final ZLinkEntrySpotContext context;

        public ProbeEntrySpot(ZLinkEntrySpotContext context) {
            this.context = context;
        }

        @Override
        public ZLinkEntrySpotContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onJoinedActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onLeaveActor(ZLinkActor actor) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnectActor(ZLinkActor actor) {
            var probe = (ProbeActor) actor;
            probe.disconnectCallbacks.incrementAndGet();
            probe.disconnectEntered.complete(null);
            return probe.disconnectTerminal;
        }
    }

    public static class ProbeActor implements ZLinkActor {
        private final AtomicInteger disconnectCallbacks = new AtomicInteger();
        private final CompletableFuture<Void> disconnectEntered = new CompletableFuture<>();
        private final CompletableFuture<Void> disconnectTerminal = new CompletableFuture<>();
        private final String actorId;
        private final ZLinkActorContext context;
        private final AtomicInteger handled = new AtomicInteger();

        ProbeActor(String actorId, ZLinkActorContext context) {
            this.actorId = actorId;
            this.context = context;
        }

        @Override
        public ZLinkActorContext context() {
            return context;
        }

        void recordHandled() {
            handled.incrementAndGet();
        }

        int handled() {
            return handled.get();
        }
    }

    public static final class CallbackProbeActor extends ProbeActor {
        final AtomicInteger duplicateCallbacks = new AtomicInteger();

        CallbackProbeActor(ZLinkActorContext context) {
            super(context.actorId(), context);
        }

        @Override
        public CompletionStage<Optional<String>> onDuplicateBind(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity current,
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                systems.zlink.framework.actors.ZLinkActorCallbackCancellation cancellation) {
            duplicateCallbacks.incrementAndGet();
            return CompletableFuture.completedFuture(Optional.empty());
        }
    }

    public static class BoundCallbackProbeActor extends ProbeActor {
        BoundCallbackProbeActor(ZLinkActorContext context) {
            super(context.actorId(), context);
        }

        public CompletionStage<Void> onSessionBound(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                systems.zlink.framework.actors.ZLinkActorCallbackCancellation cancellation) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class BoundDuplicateCallbackProbeActor extends BoundCallbackProbeActor {
        private final CompletableFuture<Void> firstDecisionEntered = new CompletableFuture<>();
        private final CompletableFuture<Optional<String>> releaseFirstDecision =
                new CompletableFuture<>();
        final List<systems.zlink.framework.actors.ZLinkSessionBindingIdentity> decidedCurrent =
                new CopyOnWriteArrayList<>();

        BoundDuplicateCallbackProbeActor(ZLinkActorContext context) {
            super(context);
        }

        @Override
        public CompletionStage<Optional<String>> onDuplicateBind(
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity current,
                systems.zlink.framework.actors.ZLinkSessionBindingIdentity incoming,
                systems.zlink.framework.actors.ZLinkActorCallbackCancellation cancellation) {
            decidedCurrent.add(current);
            if (decidedCurrent.size() == 1) {
                firstDecisionEntered.complete(null);
                return releaseFirstDecision;
            }
            return CompletableFuture.completedFuture(Optional.of("already bound"));
        }
    }

    public static final class ProbeActorFactory implements ZLinkActorFactory {
        @Override
        public CompletionStage<ZLinkActor> create(ZLinkActorContext context) {
            return CompletableFuture.completedFuture(
                    context.actorId().startsWith("bound-duplicate-")
                            ? new BoundDuplicateCallbackProbeActor(context)
                            : context.actorId().startsWith("bound-")
                                    ? new BoundCallbackProbeActor(context)
                                    : context.actorId().startsWith("callback-")
                                            ? new CallbackProbeActor(context)
                                            : new ProbeActor(context.actorId(), context));
        }
    }

    public static final class ProbeActorRequestHandler {
        @ZLinkSpotActorRequest(packetName = "request")
        public CompletionStage<ProbeReply> handle(
                ProbeEntrySpot spot,
                ProbeActor actor,
                systems.zlink.framework.ZLinkMessageContext context,
                ProbeRequest request) {
            actor.recordHandled();
            String contentType =
                    context.contentType()
                            .filter("application/x-protobuf"::equals)
                            .map(value -> ":" + value)
                            .orElse("");
            return CompletableFuture.completedFuture(
                    new ProbeReply(
                            request.value() + ":" + actor.context().actorId() + contentType));
        }
    }

    public static final class ProbeActorSendHandler {
        @ZLinkSpotActorSend(packetName = "follow-send")
        public CompletionStage<Void> handle(
                ProbeEntrySpot spot,
                ProbeActor actor,
                systems.zlink.framework.ZLinkMessageContext context,
                ProbeRequest request) {
            actor.recordHandled();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ProbeEntrySpotSendHandler
            implements ZLinkSpotPacketHandler<ProbeEntrySpot, ProbeRequest> {
        @Override
        public CompletionStage<Void> handle(ProbeEntrySpot spot, ProbeRequest request) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ProbeActorThrowSendHandler {
        @ZLinkSpotActorSend(packetName = "throw-send")
        public CompletionStage<Void> handle(ProbeActor actor, ProbeRequest request) {
            throw new IllegalStateException(request.value());
        }
    }

    public static final class ProbeActorThrowHandler {
        @ZLinkSpotActorRequest(packetName = "throw")
        public CompletionStage<ProbeReply> handle(ProbeActor actor, ProbeRequest request) {
            throw new IllegalStateException(request.value());
        }
    }

    public record ProbeRequest(String value) {}

    public record ProbeReply(String value) {}

    private static final class ProbeProtobufSerializer implements ZLinkMessageSerializer {
        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            String encoded =
                    switch (value) {
                        case ProbeRequest request -> "request:" + request.value();
                        case ProbeReply reply -> "reply:" + reply.value();
                        default ->
                                throw new IllegalArgumentException(
                                        "unsupported protobuf probe: "
                                                + value.getClass().getName());
                    };
            return ZLinkEncodedPayload.from(encoded.getBytes(StandardCharsets.UTF_8));
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            String encoded = new String(payload.bytes(), StandardCharsets.UTF_8);
            if (type == ProbeRequest.class && encoded.startsWith("request:")) {
                return type.cast(new ProbeRequest(encoded.substring(8)));
            }
            if (type == ProbeReply.class && encoded.startsWith("reply:")) {
                return type.cast(new ProbeReply(encoded.substring(6)));
            }
            throw new IllegalArgumentException(
                    "invalid protobuf probe payload for " + type.getName());
        }
    }

    private record DecodedFrame(ZLinkStreamHeader header, byte[] body) {}

    private record ReplyRecord(
            ZLinkBackendActorRef actor,
            RoutingId sourceNodeRid,
            RoutingId sourceSessionRid,
            long requestId,
            int flags,
            List<Message> parts) {}

    private record RemoteBind(
            ZLinkBackendActorRef actor, RoutingId sourceNodeRid, RoutingId sourceSessionRid) {}

    private static final class TestBackend
            implements ZLinkBackendAdapterProvider,
                    ZLinkChannelBackendAdapter,
                    ZLinkSpotBackendAdapter {
        final TestSpotNode node = new TestSpotNode();
        final TestSpot entrySpot = node.entrySpot;

        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return this;
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            return this;
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendContext createContext() {
            return new TestContext();
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkInternalSpotNode createSpotNode(
                ZLinkBackendContext context, ZLinkBackendSpotNodeMode mode) {
            return node;
        }
    }

    private static final class TestContext implements ZLinkBackendContext {
        @Override
        public void shutdown() {}

        @Override
        public String name() {
            return "test";
        }

        @Override
        public void close() {}
    }

    private static final class TestSpotNode implements ZLinkInternalSpotNode {
        @Override
        public java.util.concurrent.CompletionStage<ZLinkBackendReceived> requestToNode(
                systems.zlink.contracts.core.RoutingId targetNodeRid,
                MetadataFrame metadata,
                java.util.List<systems.zlink.contracts.messaging.Message> parts,
                java.time.Duration timeout,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        operations,
                java.util.UUID operationId,
                java.util.concurrent.CompletableFuture<Void> requestAdmission) {
            return systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory.acceptedRequest(
                    java.util.concurrent.CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode node request is unavailable")),
                    requestAdmission);
        }

        @Override
        public java.util.concurrent.CompletionStage<ZLinkBackendReceived> requestToChannel(
                String channelName,
                MetadataFrame metadata,
                java.util.List<systems.zlink.contracts.messaging.Message> parts,
                java.time.Duration timeout,
                systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry
                        operations,
                java.util.UUID operationId,
                java.util.concurrent.CompletableFuture<Void> requestAdmission) {
            return systems.zlink.framework.runtime.host.ZLinkTestAdmissionFactory.acceptedRequest(
                    java.util.concurrent.CompletableFuture.failedFuture(
                            new UnsupportedOperationException(
                                    "MeshNode channel request is unavailable")),
                    requestAdmission);
        }

        private RoutingId routingId = RoutingId.from("entry-node");
        private final TestSpot entrySpot = new TestSpot();
        private final List<ReplyRecord> noBindReplies = new CopyOnWriteArrayList<>();
        private final List<ReplyRecord> boundSessionReplies = new CopyOnWriteArrayList<>();
        private final List<RemoteBind> remoteSessionBinds = new CopyOnWriteArrayList<>();
        private RemoteSessionBindingOwner remoteSessionBindingOwner;

        @Override
        public void setRemoteSessionBindingOwner(RemoteSessionBindingOwner owner) {
            remoteSessionBindingOwner = owner;
        }

        void announceSessionBinding(ZLinkBackendActorRef actor) {
            var route = canonicalBoundSessionRoute.orElseThrow();
            remoteSessionBindingOwner
                    .apply(
                            this,
                            actor,
                            applied -> {
                                applied.bind(route);
                                remoteSessionBinds.add(
                                        new RemoteBind(
                                                actor,
                                                route.sessionOwnerNodeRid(),
                                                route.sessionRid()));
                                return CompletableFuture.completedFuture(true);
                            })
                    .toCompletableFuture()
                    .join();
        }

        private Optional<ZLinkInternalSpotNode.BoundSessionRoute> canonicalBoundSessionRoute =
                Optional.of(
                        new ZLinkInternalSpotNode.BoundSessionRoute(
                                RoutingId.from("source-node"),
                                1,
                                "source-owner",
                                1,
                                RoutingId.from("source-session"),
                                7));

        @Override
        public RoutingId routingId() {
            return routingId;
        }

        @Override
        public void setRoutingId(RoutingId routingId) {
            this.routingId = routingId;
        }

        @Override
        public void setPublisherRoutingId(RoutingId routingId) {}

        @Override
        public void setSubscriberRoutingId(RoutingId routingId) {}

        @Override
        public void setRouterBind(String endpoint) {}

        @Override
        public void setPubBind(String endpoint) {}

        @Override
        public void connectPeer(String endpoint) {}

        @Override
        public void connectPeer(RoutingId peerRid, String endpoint) {}

        @Override
        public void disconnectPeer(String endpoint) {}

        @Override
        public void disconnectPeer(RoutingId peerRid) {}

        @Override
        public ZLinkBackendSpotRouteBridge createRouteBridge() {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendSpot createSpot() {
            return new TestSpot();
        }

        @Override
        public ZLinkBackendSpot entrySpot() {
            return entrySpot;
        }

        @Override
        public ZLinkBackendActorRef createActor(String actorId, Message createRequest) {
            createRequest.close();
            return new ZLinkBackendActorRef(routingId, actorId, 1);
        }

        @Override
        public ZLinkBackendActorRef actorLookup(String actorId) {
            return new ZLinkBackendActorRef(routingId, actorId, 1);
        }

        @Override
        public CompletionStage<ZLinkBackendActorJoinResult> joinActor(
                ZLinkBackendActorRef actor,
                RoutingId targetNodeRid,
                String targetSpotId,
                List<Message> parts,
                Duration timeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletionStage<Void> destroyActor(ZLinkBackendActorRef actor, Duration timeout) {
            throw new UnsupportedOperationException();
        }

        @Override
        public boolean sendActorBoundSession(
                ZLinkBackendActorRef actor, List<Message> parts, SendFlags flags) {
            boundSessionReplies.add(new ReplyRecord(actor, null, null, 0, 0, copyParts(parts)));
            return true;
        }

        @Override
        public void replyActorNoBind(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                long requestId,
                int flags,
                List<Message> parts) {
            noBindReplies.add(
                    new ReplyRecord(
                            actor,
                            sourceNodeRid,
                            sourceSessionRid,
                            requestId,
                            flags,
                            copyParts(parts)));
        }

        @Override
        public boolean sendToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags) {

            throw new UnsupportedOperationException();
        }

        public CompletionStage<List<Message>> requestToActor(
                ZLinkServiceM6BWireCodec.ActorRouteFence target,
                List<Message> parts,
                SendFlags flags,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {

            throw new UnsupportedOperationException();
        }

        @Override
        public boolean forwardActorBoundSession(
                ZLinkBackendActorRef actor,
                RoutingId sourceNodeRid,
                RoutingId sourceSessionRid,
                List<Message> parts,
                SendFlags flags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public Optional<ZLinkInternalSpotNode.BoundSessionRoute> boundSessionRoute(
                ZLinkBackendActorRef actor) {
            return canonicalBoundSessionRoute;
        }

        @Override
        public void closeActorBoundSession(ZLinkBackendActorRef actor, Duration timeout) {}

        @Override
        public String name() {
            return "test-node";
        }

        @Override
        public void close() {}
    }

    private static final class TestSpot implements ZLinkBackendSpot {
        private String routingId = "entry-spot";
        private ZLinkBackendSpotDispatchHandler handler;
        private final ConcurrentLinkedQueue<ZLinkBackendReceived> routes =
                new ConcurrentLinkedQueue<>();
        private final AtomicLong routeRequestSequence = new AtomicLong(1);

        void raiseActorReadable(List<ZLinkBackendActorReceived> actorMessages) {
            handler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ACTOR_READABLE, actorMessages));
        }

        @Override
        public String spotId() {
            return routingId;
        }

        @Override
        public void setRoutingId(String spotId) {
            this.routingId = spotId;
        }

        @Override
        public void setSubscription(String channelName, String topic) {}

        @Override
        public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public ZLinkBackendReceived recvRoute(ZLinkBackendRecvMode mode) {
            return routes.poll();
        }

        @Override
        public boolean publish(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletionStage<Void> publishAsync(
                String channelName, String topic, List<Message> parts, SendFlags flags) {
            throw new UnsupportedOperationException();
        }

        @Override
        public CompletionStage<Void> sendToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                List<Message> parts) {
            routes.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("message-follow-source")),
                            Optional.of("message-follow-source-spot"),
                            Optional.empty(),
                            MetadataFrame.getDefaultInstance(),
                            copyParts(parts),
                            null,
                            () -> {}));
            handler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ROUTED_READABLE, List.of()));
            return CompletableFuture.completedFuture(null);
        }

        public CompletionStage<ZLinkBackendReceived> requestToSpot(
                RoutingId targetNodeRid,
                String spotId,
                long spotGeneration,
                long targetNodeGeneration,
                MetadataFrame metadata,
                List<Message> parts,
                ZLinkServiceOperationRegistry operations,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                Function<ZLinkBackendReceived, ?> replyDecoder,
                CompletableFuture<Void> requestAdmission) {
            CompletableFuture<ZLinkBackendReceived> result = new CompletableFuture<>();
            long requestSequence = routeRequestSequence.getAndIncrement();
            routes.add(
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("message-follow-source")),
                            Optional.of("message-follow-source-spot"),
                            Optional.of(requestSequence),
                            MetadataFrame.getDefaultInstance(),
                            copyParts(parts),
                            replyParts ->
                                    result.complete(
                                            new ZLinkBackendReceived(
                                                    ZLinkBackendRequestResult.OK,
                                                    Optional.of(RoutingId.from("entry-node")),
                                                    Optional.of(routingId),
                                                    Optional.of(requestSequence),
                                                    copyParts(replyParts))),
                            () -> {}));
            handler.handle(
                    new ZLinkBackendSpotDispatchInfo(
                            ZLinkBackendSpotDispatchEvent.ROUTED_READABLE, List.of()));
            return ZLinkTestAdmissionFactory.acceptedRequest(result, requestAdmission);
        }

        @Override
        public void onDispatchEvent(ZLinkBackendSpotDispatchHandler handler) {
            this.handler = handler;
        }

        @Override
        public ZLinkBackendActorJoinRequest recvActorJoin(ZLinkBackendRecvMode mode) {
            return null;
        }

        @Override
        public void replyActorJoin(
                ZLinkBackendActorJoinRequest request, int joinResultCode, List<Message> parts) {
            throw new UnsupportedOperationException();
        }

        @Override
        public String name() {
            return "test-spot";
        }

        @Override
        public void close() {}
    }

    private static List<Message> copyParts(List<Message> parts) {
        List<Message> copies = new ArrayList<>();
        for (Message part : parts) {
            copies.add(Message.from(part));
        }
        return copies;
    }
}
