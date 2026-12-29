package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.BeforeEach;
import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.channels.ZLinkRouteRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteSendHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.handlers.ZLinkHandlerGroup;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.binding.spot.OwnerKind;
import systems.zlink.framework.runtime.internal.binding.spot.ReadyRecord;
import systems.zlink.framework.runtime.internal.binding.spot.ReceiveRecord;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.ArrayBlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkMeshApplicationDispatcherTest {
    private static final String FLOW_ID = "018f0000-0000-7000-8000-000000000001";

    @Test
    void recordsMissingHandlerDropsWithDefaultDiagnostics() throws Exception {
        var events = new java.util.concurrent.LinkedBlockingQueue<Map<String, String>>();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.install(
                        new systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics
                                .Sink() {
                            @Override
                            public void increment(String name, Map<String, String> tags) {
                                assertEquals("zlink.mesh_node.messages.dropped", name);
                                events.add(tags);
                            }
                        })) {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://metrics-missing-handler");
            ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);
            dispatcher.accept(record(RecordKind.NODE_SEND, null, "missing"));
            assertEquals(
                    Map.of(
                            "mesh_name",
                            "game",
                            "surface",
                            "node",
                            "message_kind",
                            "send",
                            "reason",
                            "no_handler"),
                    events.poll(2, TimeUnit.SECONDS));
            dispatcher.accept(record(RecordKind.CHANNEL_SEND, "unregistered", "missing"));
            assertEquals(
                    Map.of(
                            "mesh_name",
                            "game",
                            "surface",
                            "channel",
                            "message_kind",
                            "send",
                            "reason",
                            "no_handler"),
                    events.poll(2, TimeUnit.SECONDS));
            assertTrue(events.isEmpty());
        }
    }

    @Test
    void recordsTypedSendDecodeFailureBeforeHandlerWithDefaultDiagnostics() throws Exception {
        CompletableFuture<Map<String, String>> event = new CompletableFuture<>();
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics.install(
                        new systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics
                                .Sink() {
                            @Override
                            public void increment(String name, Map<String, String> tags) {
                                assertEquals("zlink.mesh_node.messages.dropped", name);
                                assertTrue(event.complete(tags), "one send has one terminal drop");
                            }
                        })) {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://metrics-decode");
            mesh.addRouteSendHandler(NodeHandler.class, String.class);
            dispatcher(mesh)
                    .accept(
                            record(
                                    RecordKind.NODE_SEND,
                                    null,
                                    "body",
                                    Map.of(),
                                    "application/unknown",
                                    null));
            assertEquals(
                    Map.of(
                            "mesh_name",
                            "game",
                            "surface",
                            "node",
                            "message_kind",
                            "send",
                            "reason",
                            "decode_error"),
                    event.get(2, TimeUnit.SECONDS));
            assertFalse(NodeHandler.received.isDone());
        }
    }

    @BeforeEach
    void resetHandlers() {
        NodeHandler.received = new CompletableFuture<>();
        ChannelHandler.received = new CompletableFuture<>();
        ChannelRouteHandler.received = new CompletableFuture<>();
        ChannelRouteHandler.metadata = new CompletableFuture<>();
        NodeHandler.metadata = new CompletableFuture<>();
        NodeHandler.contentType = new CompletableFuture<>();
        ChannelHandler.metadata = new CompletableFuture<>();
        ScannedChannelHandler.received = new CompletableFuture<>();
        ScannedChannelRouteHandler.received = new CompletableFuture<>();
        GatedNodeHandler.started = new CompletableFuture<>();
        GatedNodeHandler.release = new CompletableFuture<>();
        GatedNodeHandler.completedCount = new AtomicInteger();
        GatedNodeHandler.completed = new CompletableFuture<>();
        GatedNodeHandler.threeCompleted = new CompletableFuture<>();
        ProtocolRequestHandler.received = new CompletableFuture<>();
        FlowChannelRequestHandler.received = new CompletableFuture<>();
    }

    @Test
    void dispatchesNodeSendThroughTypedRouteHandler() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-node");
        mesh.addRouteSendHandler(NodeHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(
                record(RecordKind.NODE_SEND, null, "node-value", Map.of("trace-id", "node-trace")));

        assertEquals("node-value@source-node", NodeHandler.received.get(2, TimeUnit.SECONDS));
        assertEquals(
                Map.of("trace-id", "node-trace"), NodeHandler.metadata.get(2, TimeUnit.SECONDS));
    }

    @RepeatedTest(100)
    void saturatedCallerRunsExecutorDoesNotBlockMeshReceiveThread() throws Exception {
        var firstStarted = new CountDownLatch(1);
        var firstRelease = new CountDownLatch(1);
        var targetStarted = new CountDownLatch(1);
        var targetRelease = new CountDownLatch(1);
        var queuedSubmitted = new CountDownLatch(1);
        var executorSubmissions = new AtomicInteger();
        var targetThread = new AtomicReference<String>();
        BlockingMeshHandler.firstStarted = firstStarted;
        BlockingMeshHandler.firstRelease = firstRelease;
        BlockingMeshHandler.targetStarted = targetStarted;
        BlockingMeshHandler.targetRelease = targetRelease;
        BlockingMeshHandler.targetThread = targetThread;

        var executor =
                new ThreadPoolExecutor(
                        1,
                        1,
                        0,
                        TimeUnit.MILLISECONDS,
                        new ArrayBlockingQueue<>(1),
                        new ThreadPoolExecutor.CallerRunsPolicy()) {
                    @Override
                    public void execute(Runnable command) {
                        super.execute(command);
                        if (executorSubmissions.incrementAndGet() == 2) {
                            queuedSubmitted.countDown();
                        }
                    }
                };
        var dispatcher = blockingMeshDispatcher(executor);
        var receiveReturned = new CountDownLatch(1);
        var receiveFailure = new AtomicReference<Throwable>();
        var ingress =
                new Thread(
                        () -> {
                            try {
                                dispatcher.accept(
                                        record(RecordKind.CHANNEL_SEND, "target", "target"));
                            } catch (Throwable failure) {
                                receiveFailure.set(failure);
                            } finally {
                                receiveReturned.countDown();
                            }
                        },
                        "mesh-ingress-caller-runs-test");
        try {
            dispatcher.accept(record(RecordKind.CHANNEL_SEND, "first", "first"));
            assertTrue(firstStarted.await(2, TimeUnit.SECONDS));
            dispatcher.accept(record(RecordKind.CHANNEL_SEND, "queued", "queued"));
            assertTrue(queuedSubmitted.await(2, TimeUnit.SECONDS));
            assertEquals(1, executor.getQueue().size());

            ingress.start();
            assertTrue(targetStarted.await(2, TimeUnit.SECONDS));
            assertTrue(
                    receiveReturned.await(2, TimeUnit.SECONDS),
                    "Mesh receive must return while the handler is blocked");
            assertNull(receiveFailure.get());
            assertNotEquals(ingress.getName(), targetThread.get());
        } finally {
            firstRelease.countDown();
            targetRelease.countDown();
            if (ingress.isAlive()) ingress.join(TimeUnit.SECONDS.toMillis(2));
            executor.shutdown();
            executor.awaitTermination(2, TimeUnit.SECONDS);
        }
    }

    @RepeatedTest(100)
    @Timeout(10)
    void inlineExecutorDoesNotBlockMeshReceiveThread() throws Exception {
        var targetStarted = new CountDownLatch(1);
        var targetRelease = new CountDownLatch(1);
        var targetThread = new AtomicReference<String>();
        BlockingMeshHandler.firstStarted = new CountDownLatch(1);
        BlockingMeshHandler.firstRelease = new CountDownLatch(1);
        BlockingMeshHandler.targetStarted = targetStarted;
        BlockingMeshHandler.targetRelease = targetRelease;
        BlockingMeshHandler.targetThread = targetThread;
        var startHandler = new CountDownLatch(1);
        var receiveReturned = new CompletableFuture<Boolean>();
        var receiveFailure = new AtomicReference<Throwable>();
        Runnable receive =
                () -> {
                    Thread receiver = Thread.currentThread();
                    Executor inline =
                            command -> {
                                // Inline submission on ingress would wait on its own return.
                                if (Thread.currentThread() == receiver) {
                                    receiveReturned.complete(false);
                                }
                                BlockingMeshHandler.awaitLatch(startHandler);
                                command.run();
                            };
                    try {
                        blockingMeshDispatcher(inline)
                                .accept(record(RecordKind.CHANNEL_SEND, "target", "target"));
                    } catch (Throwable failure) {
                        receiveFailure.set(failure);
                    } finally {
                        receiveReturned.complete(true);
                    }
                };
        var ingress =
                Thread.ofPlatform().daemon().name("mesh-ingress-inline-test").unstarted(receive);
        try {
            try {
                ingress.start();
                assertTrue(
                        receiveReturned.get(),
                        "Mesh receive must return while the handler is blocked");
                assertNull(receiveFailure.get());
            } finally {
                startHandler.countDown();
            }
            targetStarted.await();
            assertNotEquals(ingress.getName(), targetThread.get());
        } finally {
            targetRelease.countDown();
        }
    }

    private static ZLinkMeshApplicationDispatcher blockingMeshDispatcher(Executor executor) {
        var mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-executor-handoff");
        mesh.channelName("first").server().addSendHandler(BlockingMeshHandler.class, String.class);
        mesh.channelName("queued").server().addSendHandler(BlockingMeshHandler.class, String.class);
        mesh.channelName("target").server().addSendHandler(BlockingMeshHandler.class, String.class);
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        options.useHandlerExecutor(executor);
        return new ZLinkMeshApplicationDispatcher(
                mesh,
                new ZLinkStringMessageSerializer(),
                options.registration(),
                ZLinkHandlerActivator.reflection(),
                (token, parts) -> {
                    throw new AssertionError("send dispatch must not reply");
                });
    }

    @Test
    void dispatchesWireContentTypeFrameWhenRecordOmitsDecodedContentType() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-wire-content-type");
        mesh.addRouteSendHandler(NodeHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(recordWithWireContentType("wire-value", "application/json"));

        assertEquals("application/json", NodeHandler.contentType.get(2, TimeUnit.SECONDS));
    }

    @Test
    void dispatchesChannelSendThroughTypedChannelHandler() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-channel");
        mesh.channelName("play").server().addSendHandler(ChannelHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(
                record(RecordKind.CHANNEL_SEND, "play", "channel-value", Map.of("tenant", "blue")));

        assertEquals("channel-value@play", ChannelHandler.received.get(2, TimeUnit.SECONDS));
        assertEquals(Map.of("tenant", "blue"), ChannelHandler.metadata.get(2, TimeUnit.SECONDS));
    }

    @Test
    void channelRouteSendHandlerObservesAuthenticatedSourceNodeRid() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-channel-route");
        mesh.channelName("play")
                .server()
                .addRouteSendHandler(ChannelRouteHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(record(RecordKind.CHANNEL_SEND, "play", "channel-route-value", Map.of()));

        assertEquals(
                "channel-route-value@source-node@play",
                ChannelRouteHandler.received.get(2, TimeUnit.SECONDS));
    }

    @Test
    void channelRouteSendHandlerReadsMetadataFromServiceFrameWhenHeaderIsEmpty() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-channel-route-frame-metadata");
        mesh.channelName("play")
                .server()
                .addRouteSendHandler(ChannelRouteHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(
                recordWithFrameMetadata(
                        RecordKind.CHANNEL_SEND,
                        "play",
                        "frame-metadata",
                        Map.of("trace-id", "from-service-frame")));

        assertEquals(
                "frame-metadata@source-node@play",
                ChannelRouteHandler.received.get(2, TimeUnit.SECONDS));
        assertEquals(
                Map.of("trace-id", "from-service-frame"),
                ChannelRouteHandler.metadata.get(2, TimeUnit.SECONDS));
    }

    @Test
    void channelHandlerGroupAcceptsRouteSendHandlerWithSourceNodeRid() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-scanned-channel-route");
        mesh.channelName("report").server().addHandlerGroup("ops");
        ZLinkFrameworkRegistration framework = new ZLinkFrameworkRegistration();
        framework.handlerPackageMarkers().add(ZLinkMeshApplicationDispatcherTest.class);
        ZLinkMeshApplicationDispatcher dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        framework,
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> {
                            throw new AssertionError("send dispatch must not reply");
                        });

        dispatcher.accept(record(RecordKind.CHANNEL_SEND, "report", "group-route-value"));

        assertEquals(
                "group-route-value@source-node@report",
                ScannedChannelRouteHandler.received.get(2, TimeUnit.SECONDS));
    }

    @Test
    void rejectsUnknownIncomingContentTypeBeforeRequestHandler() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-unknown-content-type");
        mesh.addRouteRequestHandler(ProtocolRequestHandler.class, String.class, String.class);
        CompletableFuture<ZLinkFrameworkErrorKind> replyKind = new CompletableFuture<>();
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);

        dispatcher.accept(
                record(
                        RecordKind.NODE_REQUEST,
                        null,
                        "valid-json-body",
                        Map.of(),
                        "application/x-unregistered",
                        parts -> replyKind.complete(ZLinkFrameworkErrorReply.kind(parts))));

        assertEquals(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, replyKind.get(2, TimeUnit.SECONDS));
        assertFalse(ProtocolRequestHandler.received.isDone());
    }

    @Test
    void missingMeshRequestHandlerReleasesPermitBeforeFrameworkReply() throws Exception {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile
                                .BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1))) {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://mesh-dispatch-missing-handler-permit");
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            permit.queued();
            var atReply = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
            var reply = new CompletableFuture<ZLinkFrameworkErrorKind>();
            var record =
                    record(
                            RecordKind.NODE_REQUEST,
                            null,
                            "missing",
                            Map.of(),
                            null,
                            parts -> {
                                atReply.set(queue.snapshot());
                                reply.complete(ZLinkFrameworkErrorReply.kind(parts));
                            });

            try (var ignored = ZLinkApplicationJobContext.enterQueued(permit)) {
                dispatcher(mesh).accept(record);
            }

            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, reply.get(2, TimeUnit.SECONDS));
            assertEquals(0, atReply.get().permitsInUse());
            assertEquals(0, atReply.get().queuedApplicationJobs());
        }
    }

    @Test
    void missingMeshRequestHandlerReleasesPermitBeforeReplyTokenSubmission() throws Exception {
        try (var queue =
                new ZLinkApplicationJobQueue(
                        systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile
                                .BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1))) {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://mesh-dispatch-missing-handler-token-permit");
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            permit.queued();
            var atReply = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
            var reply = new CompletableFuture<ZLinkFrameworkErrorKind>();
            var token =
                    systems.zlink.framework.runtime.internal.binding.spot.ReplyTokenTesting.token();
            var record = recordWithReplyToken(RecordKind.NODE_REQUEST, "missing", token, () -> {});
            var dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            new ZLinkFrameworkRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            (replyToken, parts) -> {
                                assertEquals(token, replyToken);
                                atReply.set(queue.snapshot());
                                reply.complete(ZLinkFrameworkErrorReply.kind(parts));
                            });

            try (var ignored = ZLinkApplicationJobContext.enterQueued(permit)) {
                dispatcher.accept(record);
            }

            assertEquals(ZLinkFrameworkErrorKind.NOT_FOUND, reply.get(2, TimeUnit.SECONDS));
            assertEquals(0, atReply.get().permitsInUse());
            assertEquals(0, atReply.get().queuedApplicationJobs());
        }
    }

    @Test
    void nodeReplyWriteFailureReportsMissingPathWithoutRepliedTrace() throws Exception {
        List<String> traces = new CopyOnWriteArrayList<>();
        CompletableFuture<String> dispatchError = new CompletableFuture<>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler traceHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        traces.add(message);
                        if (message.contains("event_id=zlink.dispatch_error")
                                && message.contains("reason=reply_path_missing")) {
                            dispatchError.complete(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.setLevel(Level.ALL);
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(traceHandler);
        try {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://mesh-reply-write-failure");
            mesh.addRouteRequestHandler(ProtocolRequestHandler.class, String.class, String.class);
            ZLinkFrameworkRegistration framework = new ZLinkFrameworkRegistration();
            framework.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            ZLinkMeshApplicationDispatcher dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            framework,
                            ZLinkHandlerActivator.reflection(),
                            (token, parts) -> {
                                throw new IllegalStateException("reply path closed");
                            });

            dispatcher.accept(
                    record(
                            RecordKind.NODE_REQUEST,
                            null,
                            "request",
                            Map.of(),
                            null,
                            ignored -> {
                                throw new IllegalStateException("reply path closed");
                            }));

            assertTrue(dispatchError.get(2, TimeUnit.SECONDS).contains("action=drop"));
            assertFalse(traces.stream().anyMatch(line -> line.contains("phase=replied")));
        } finally {
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(traceHandler);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void routeMeshRequestPreservesInboundFlowAcrossServerTraces() throws Exception {
        FlowChannelRequestHandler.release = new CompletableFuture<>();
        AtomicInteger terminalCount = new AtomicInteger();
        List<String> traces = new CopyOnWriteArrayList<>();
        CompletableFuture<String> repliedTrace = new CompletableFuture<>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler traceHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        if (!message.contains("channel=flow-profile")) {
                            return;
                        }
                        traces.add(message);
                        if (message.contains("phase=replied")
                                && terminalCount.incrementAndGet() == 2) {
                            repliedTrace.complete(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.setLevel(Level.ALL);
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(traceHandler);
        try {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://mesh-flow-profile");
            mesh.channelName("flow-profile")
                    .server()
                    .addRequestHandler(FlowChannelRequestHandler.class, String.class, String.class);
            var workers = new ZLinkManualDispatchExecutor();
            var options =
                    new systems.zlink.framework.runtime.configuration
                            .DefaultZLinkFrameworkOptions();
            options.useHandlerExecutor(workers);
            var framework = options.registration();
            framework.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            ZLinkMeshApplicationDispatcher dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            framework,
                            ZLinkHandlerActivator.reflection(),
                            (token, parts) -> {});

            dispatcher.accept(recordWithFlow());
            workers.drain();
            FlowChannelRequestHandler.received.get(2, TimeUnit.SECONDS);
            dispatcher.accept(recordWithFlow());
            workers.drain();
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(
                    2L,
                    traces.stream().filter(line -> line.contains("phase=admitted")).count(),
                    traces.toString());
            assertEquals(
                    2L,
                    traces.stream().filter(line -> line.contains("phase=dispatched")).count(),
                    traces.toString());
            assertFalse(repliedTrace.isDone());
            assertEquals(0, terminalCount.get());
            FlowChannelRequestHandler.release.complete(null);
            repliedTrace.get(2, TimeUnit.SECONDS);
            for (String phase : List.of("received", "admitted", "dispatched", "replied")) {
                assertTrue(
                        traces.stream()
                                .anyMatch(
                                        line ->
                                                line.contains("phase=" + phase)
                                                        && line.contains("flow=" + FLOW_ID)
                                                        && line.contains("origin=application")),
                        () -> "missing inbound flow on " + phase + ": " + traces);
            }
        } finally {
            FlowChannelRequestHandler.release.complete(null);
            FlowChannelRequestHandler.release = CompletableFuture.completedFuture(null);
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(traceHandler);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void routeMeshRequestRejectsMalformedInboundFlowAsCorrelatedProtocolError() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-malformed-flow-profile");
        mesh.channelName("flow-profile")
                .server()
                .addRequestHandler(FlowChannelRequestHandler.class, String.class, String.class);
        ZLinkFrameworkRegistration framework = new ZLinkFrameworkRegistration();
        framework.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        ZLinkMeshApplicationDispatcher dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        framework,
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> {});

        for (MalformedFlow malformed :
                List.of(
                        new MalformedFlow("not-a-uuid", 3, "0123456789abcdeffedcba9876543201"),
                        new MalformedFlow(FLOW_ID, 99, "0123456789abcdeffedcba9876543202"))) {
            CompletableFuture<ErrorReply> reply = new CompletableFuture<>();

            dispatcher.accept(
                    recordWithMalformedFlow(
                            malformed,
                            parts -> {
                                ZLinkChannelEnvelope.Header header =
                                        ZLinkChannelEnvelope.decodeHeader(parts.get(0), false);
                                reply.complete(
                                        new ErrorReply(
                                                ZLinkFrameworkErrorReply.kind(parts),
                                                header.correlationId()));
                            }));

            assertEquals(
                    new ErrorReply(ZLinkFrameworkErrorKind.PROTOCOL_ERROR, malformed.correlationId),
                    reply.get(2, TimeUnit.SECONDS));
        }
        assertFalse(FlowChannelRequestHandler.received.isDone());
    }

    @Test
    void malformedReplyRouteMatchesSharedProtobufContract() throws Exception {
        var events = new java.util.concurrent.LinkedBlockingQueue<String>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler listener =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().contains("event_id=zlink.dispatch_error"))
                            events.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.setLevel(Level.ALL);
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(listener);
        try {
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://shared-malformed-reply-route");
            mesh.channelName("play");
            var framework = new ZLinkFrameworkRegistration();
            framework.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            framework,
                            ZLinkHandlerActivator.reflection(),
                            (token, parts) -> {
                                throw new AssertionError("record callback must own replies");
                            });
            var duplicate =
                    zlink.framework.channel.v1.ChannelHeaderV1.MetadataEntry.newBuilder()
                            .setKey("bad")
                            .setValue("first")
                            .build();
            var duplicateMetadata =
                    zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader.newBuilder()
                            .setKindValue(1)
                            .setChannelName("play")
                            .setMessageName("String")
                            .setContentType("application/json")
                            .setCorrelationId("reply-correlation")
                            .addMetadata(duplicate)
                            .addMetadata(duplicate.toBuilder().setValue("last"))
                            .build()
                            .toByteArray();
            var invalidCorrelation =
                    zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader.newBuilder()
                            .setKindValue(1)
                            .setChannelName("play")
                            .setMessageName("String")
                            .setContentType("application/json")
                            .setCorrelationId("x".repeat(65))
                            .build()
                            .toByteArray();
            byte[][] headers = {duplicateMetadata, invalidCorrelation, {0x08}};
            boolean[] replyExpected = {true, false, false};
            String[] ids = {"duplicate-metadata", "correlation-65", "parse-failure"};
            for (int i = 0; i < headers.length; i++) {
                boolean request = true;
                for (var kind :
                        List.of(
                                RecordKind.NODE_REQUEST,
                                RecordKind.CHANNEL_REQUEST,
                                RecordKind.NODE_SEND,
                                RecordKind.CHANNEL_SEND)) {
                    request = kind == RecordKind.NODE_REQUEST || kind == RecordKind.CHANNEL_REQUEST;
                    var reply = new CompletableFuture<ZLinkChannelEnvelope.Header>();
                    var closed = new CompletableFuture<Void>();
                    try (var base = record(kind, "play", "request")) {
                        dispatcher.accept(
                                new ZLinkMeshDispatchRecord(
                                        base.owner(),
                                        base.receive(),
                                        List.of(Message.from(headers[i]), Message.from("request")),
                                        parts ->
                                                reply.complete(
                                                        ZLinkChannelEnvelope.decodeHeader(
                                                                parts.get(0), false)),
                                        () -> closed.complete(null)));
                    }
                    closed.get(2, TimeUnit.SECONDS);
                    boolean expectedReply = request && replyExpected[i];
                    assertEquals(expectedReply, reply.isDone(), ids[i] + ":" + kind);
                    if (expectedReply) {
                        assertEquals(ZLinkChannelEnvelope.KIND_ERROR, reply.get().kind(), ids[i]);
                        assertEquals("reply-correlation", reply.get().correlationId(), ids[i]);
                        assertEquals("protocol_error", reply.get().errorCode(), ids[i]);
                    }
                    String event = events.poll(2, TimeUnit.SECONDS);
                    assertTrue(event != null && event.contains("reason=invalid_frame"), ids[i]);
                    assertTrue(
                            event.contains("action=" + (expectedReply ? "reply_error" : "drop")),
                            ids[i]);
                    assertTrue(events.isEmpty(), ids[i] + ": one dispatch error");
                }
            }
        } finally {
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(listener);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void scannedChannelHandlerUsesMatchingChannelNameWithoutManualGroupMapping() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-scanned-channel");
        mesh.channelName("play");
        ZLinkFrameworkRegistration framework = new ZLinkFrameworkRegistration();
        framework.handlerPackageMarkers().add(ZLinkMeshApplicationDispatcherTest.class);
        ZLinkMeshApplicationDispatcher dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        framework,
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> {
                            throw new AssertionError("send dispatch must not reply");
                        });

        dispatcher.accept(record(RecordKind.CHANNEL_SEND, "play", "scanned"));

        assertEquals("scanned@play", ScannedChannelHandler.received.get(2, TimeUnit.SECONDS));
    }

    @Test
    void sealedMeshRejectsApplicationBeforeHandlerClaim() {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-draining");
        mesh.addRouteSendHandler(NodeHandler.class, String.class);
        ZLinkMeshDrainCoordinator drains = new ZLinkMeshDrainCoordinator(List.of("game"));
        drains.sealAndAwaitZero("game");
        ZLinkMeshApplicationDispatcher dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        new ZLinkFrameworkRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> parts.forEach(Message::close),
                        drains);

        dispatcher.accept(record(RecordKind.NODE_SEND, null, "rejected"));

        assertEquals(false, NodeHandler.received.isDone());
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,false,false,false,false", "false,false,true,false,false",
                "false,true,false,false,false", "false,true,true,false,false",
        "true,false,false,false,false", "true,false,true,false,false",
                "true,true,false,false,false", "true,true,true,false,false",
        "false,false,false,true,false", "false,false,true,true,false",
                "false,true,false,true,false", "false,true,true,true,false",
        "true,false,false,true,false", "true,false,true,true,false", "true,true,false,true,false",
                "true,true,true,true,false",
        "false,false,false,true,true", "false,true,false,true,true", "true,false,true,true,true",
                "true,true,true,true,true"
    })
    void sameNamespaceStartsNextBeforePriorTerminal(
            boolean channel,
            boolean firstRequest,
            boolean secondRequest,
            boolean nextBatch,
            boolean failFirst)
            throws Exception {
        var probe = new NamespaceProbe();
        var activations = new ZLinkTrackingHandlerActivator();
        namespaceProbe = probe;
        var workers = new ZLinkManualDispatchExecutor();
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        options.useHandlerExecutor(workers);
        var framework = options.registration();
        framework.inboundDispatch().setMaxQueuedApplicationJobs(2);
        var mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://namespace-start-order");
        if (channel) {
            var server = mesh.channelName("play").server();
            server.addSendHandler(NamespaceSend.class, String.class);
            server.addRequestHandler(NamespaceRequest.class, String.class, String.class);
        } else {
            mesh.addRouteSendHandler(NamespaceRouteSend.class, String.class);
            mesh.addRouteRequestHandler(NamespaceRouteRequest.class, String.class, String.class);
        }
        var drains = new ZLinkMeshDrainCoordinator(List.of("game"));
        var dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        framework,
                        activations,
                        (token, parts) -> {
                            throw new AssertionError("unexpected native reply");
                        },
                        drains);
        var firstRelease = new CompletableFuture<Void>();
        var secondRelease = new CompletableFuture<Void>();
        var firstReply = new CompletableFuture<String>();
        var secondReply = new CompletableFuture<String>();
        try {
            var firstOwned =
                    submitNamespaceRecord(
                            dispatcher,
                            framework,
                            channel,
                            firstRequest,
                            "first",
                            firstReply,
                            firstRelease);
            if (nextBatch) {
                workers.drain();
                assertEquals(List.of("first"), probe.starts);
            }
            submitNamespaceRecord(
                    dispatcher,
                    framework,
                    channel,
                    secondRequest,
                    "second",
                    secondReply,
                    secondRelease);
            workers.drain();
            secondRelease.get(2, TimeUnit.SECONDS);
            if (secondRequest) secondReply.get(2, TimeUnit.SECONDS);
            assertEquals(List.of("first", "second"), probe.starts);
            assertEquals(List.of("second"), probe.completions);
            assertFalse(firstRelease.isDone());
            assertEquals("first", firstOwned.parts().getLast().toUtf8String());
            assertEquals(2, activations.opened.get());
            assertEquals(1, activations.closed.get());
            assertFalse(firstReply.isDone());
            assertEquals(0, framework.applicationJobQueue().snapshot().permitsInUse());
            var stopping = drains.sealAndAwaitZero("game").toCompletableFuture();
            assertFalse(stopping.isDone());
            if (failFirst)
                probe.release.completeExceptionally(
                        new IllegalStateException("namespace-terminal-failure"));
            else probe.release.complete(null);
            workers.drain();
            firstRelease.get(2, TimeUnit.SECONDS);
            if (firstRequest)
                assertEquals(
                        failFirst ? "error:INTERNAL_FAILURE" : "first-reply",
                        firstReply.get(2, TimeUnit.SECONDS));
            stopping.get(2, TimeUnit.SECONDS);
            assertEquals(List.of("second", "first"), probe.completions);
            assertEquals(2, activations.closed.get());
        } finally {
            probe.release.complete(null);
            workers.drain();
            namespaceProbe = null;
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.CsvSource({
        "false,false,false", "false,true,true", "false,false,true",
        "true,false,false", "true,true,true", "true,false,true"
    })
    void sameNamespaceOverlapsSynchronousHandlers(
            boolean channel, boolean firstRequest, boolean secondRequest) throws Exception {
        var probe = new NamespaceProbe();
        probe.blockSynchronously = true;
        namespaceProbe = probe;
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        try (var workers = java.util.concurrent.Executors.newFixedThreadPool(2)) {
            options.useHandlerExecutor(workers);
            var framework = options.registration();
            framework.workers().maxThreads(2);
            var mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://namespace-sync-overlap");
            if (channel) {
                var server = mesh.channelName("play").server();
                server.addSendHandler(NamespaceSend.class, String.class);
                server.addRequestHandler(NamespaceRequest.class, String.class, String.class);
            } else {
                mesh.addRouteSendHandler(NamespaceRouteSend.class, String.class);
                mesh.addRouteRequestHandler(
                        NamespaceRouteRequest.class, String.class, String.class);
            }
            var drains = new ZLinkMeshDrainCoordinator(List.of("game"));
            var activations = new ZLinkTrackingHandlerActivator();
            var dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            framework,
                            activations,
                            (token, parts) -> {
                                throw new AssertionError("unexpected native reply");
                            },
                            drains);
            var firstReply = new CompletableFuture<String>();
            var secondReply = new CompletableFuture<String>();
            var firstReleased = new CompletableFuture<Void>();
            var secondReleased = new CompletableFuture<Void>();
            try {
                submitNamespaceRecord(
                        dispatcher,
                        framework,
                        channel,
                        firstRequest,
                        "first",
                        firstReply,
                        firstReleased);
                assertTrue(probe.firstEntered.await(2, TimeUnit.SECONDS));
                submitNamespaceRecord(
                        dispatcher,
                        framework,
                        channel,
                        secondRequest,
                        "second",
                        secondReply,
                        secondReleased);
                assertTrue(
                        probe.secondEntered.await(2, TimeUnit.SECONDS),
                        "second synchronous handler must enter before first is released");
                secondReleased.get(2, TimeUnit.SECONDS);
                if (secondRequest)
                    assertEquals("second-reply", secondReply.get(2, TimeUnit.SECONDS));
                var stopping = drains.sealAndAwaitZero("game").toCompletableFuture();
                assertFalse(stopping.isDone());
                probe.release.complete(null);
                firstReleased.get(2, TimeUnit.SECONDS);
                if (firstRequest) assertEquals("first-reply", firstReply.get(2, TimeUnit.SECONDS));
                stopping.get(2, TimeUnit.SECONDS);
                assertEquals(2, activations.closed.get());
            } finally {
                probe.release.complete(null);
                namespaceProbe = null;
            }
        }
    }

    private static ZLinkMeshDispatchRecord submitNamespaceRecord(
            ZLinkMeshApplicationDispatcher dispatcher,
            ZLinkFrameworkRegistration framework,
            boolean channel,
            boolean request,
            String value,
            CompletableFuture<String> reply,
            CompletableFuture<Void> released) {
        var kind =
                channel
                        ? (request ? RecordKind.CHANNEL_REQUEST : RecordKind.CHANNEL_SEND)
                        : (request ? RecordKind.NODE_REQUEST : RecordKind.NODE_SEND);
        var base =
                record(
                        kind,
                        channel ? "play" : null,
                        value,
                        Map.of(),
                        null,
                        request
                                ? parts -> {
                                    var failure = ZLinkFrameworkErrorReply.failure(parts);
                                    reply.complete(
                                            failure == null
                                                    ? parts.getLast().toUtf8String()
                                                    : "error:" + failure.kind());
                                }
                                : null);
        var permit =
                framework
                        .applicationJobQueue()
                        .acquire(
                                systems.zlink.framework.runtime.internal.dispatch
                                        .ZLinkApplicationJobQueue.Origin.LOCAL)
                        .toCompletableFuture()
                        .join();
        var owned =
                new ZLinkMeshDispatchRecord(
                        base.owner(),
                        base.receive(),
                        base.parts(),
                        base.frameworkReply(),
                        () -> assertTrue(released.complete(null)),
                        base.applicationMetadata());
        try (var scope =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext.enter(
                        permit)) {
            dispatcher.accept(owned);
        } finally {
            permit.abandonReservation();
        }
        return owned;
    }

    private static volatile NamespaceProbe namespaceProbe;

    private static final class NamespaceProbe {
        boolean blockSynchronously;
        final CountDownLatch firstEntered = new CountDownLatch(1);
        final CountDownLatch secondEntered = new CountDownLatch(1);
        final List<String> starts = new CopyOnWriteArrayList<>();
        final List<String> completions = new CopyOnWriteArrayList<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();

        CompletionStage<String> invoke(String value) {
            starts.add(value);
            if (value.equals("first")) {
                firstEntered.countDown();
                if (blockSynchronously) release.join();
            } else secondEntered.countDown();
            return (value.equals("first") ? release : CompletableFuture.<Void>completedFuture(null))
                    .whenComplete((ignored, error) -> completions.add(value))
                    .thenApply(ignored -> value + "-reply");
        }
    }

    public static final class NamespaceSend implements ZLinkSendHandler<String> {
        public CompletionStage<Void> handle(String value, ZLinkMessageContext context) {
            return namespaceProbe.invoke(value).thenApply(ignored -> null);
        }
    }

    public static final class NamespaceRequest implements ZLinkRequestHandler<String, String> {
        public CompletionStage<String> handle(String value, ZLinkMessageContext context) {
            return namespaceProbe.invoke(value);
        }
    }

    public static final class NamespaceRouteSend implements ZLinkRouteSendHandler<String> {
        public CompletionStage<Void> handle(String value, ZLinkRouteMessageContext context) {
            return namespaceProbe.invoke(value).thenApply(ignored -> null);
        }
    }

    public static final class NamespaceRouteRequest
            implements ZLinkRouteRequestHandler<String, String> {
        public CompletionStage<String> handle(String value, ZLinkRouteMessageContext context) {
            return namespaceProbe.invoke(value);
        }
    }

    @Test
    void localNodeSendOwnsPayloadAndCompletesAdmissionBeforeHandler() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-local-node-send");
        mesh.addRouteSendHandler(GatedNodeHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);
        List<Message> parts =
                ZLinkChannelEnvelope.encode(
                        new ZLinkChannelEnvelope.Header(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                null,
                                "String",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        Message.from("owned-value".getBytes(StandardCharsets.UTF_8)));

        Integer status =
                dispatcher
                        .submitLocalNodeSend(
                                RoutingId.from("source-node"),
                                MetadataFrame.getDefaultInstance(),
                                parts)
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
        parts.forEach(Message::close);

        assertEquals(0, status);
        assertEquals("owned-value@source-node", GatedNodeHandler.started.get(2, TimeUnit.SECONDS));
        assertFalse(GatedNodeHandler.release.isDone());
        assertEquals(0, GatedNodeHandler.completedCount.get());

        GatedNodeHandler.release.complete(null);

        assertEquals(1, GatedNodeHandler.completed.get(2, TimeUnit.SECONDS));
    }

    @Test
    void localNodeSendUsesTheHostQueueWithoutReusingSocketHwm() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-local-node-capacity");
        mesh.configureRouterSocket().setReceiveHighWaterMark(1);
        mesh.addRouteSendHandler(GatedNodeHandler.class, String.class);
        var workers = new ZLinkManualDispatchExecutor();
        var options =
                new systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions();
        options.useHandlerExecutor(workers);
        var framework = options.registration();
        framework.inboundDispatch().setMaxQueuedApplicationJobs(1);
        var dispatcher =
                new ZLinkMeshApplicationDispatcher(
                        mesh,
                        new ZLinkStringMessageSerializer(),
                        framework,
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> {
                            throw new AssertionError("send dispatch must not reply");
                        });
        try {
            assertEquals(0, submitLocal(dispatcher, "String", "queued"));
            CompletionStage<Integer> waiting = submitLocalAsync(dispatcher, "String", "waiting");
            assertFalse(GatedNodeHandler.started.isDone());
            // Spec 04 §3 — same-host created jobs wait ONLY on job memory, NOT on job count M.
            assertTrue(waiting.toCompletableFuture().isDone());
            assertEquals(0, waiting.toCompletableFuture().get(2, TimeUnit.SECONDS));
            var snapshot = framework.applicationJobQueue().snapshot();
            assertEquals(2, snapshot.queuedApplicationJobs());
            assertEquals(0, snapshot.capacityWaiters());
            workers.drain();
            var third = submitLocalAsync(dispatcher, "String", "third");
            workers.drain();
            assertEquals(0, third.toCompletableFuture().get(2, TimeUnit.SECONDS));
            workers.drain();
            assertFalse(GatedNodeHandler.release.isDone());
            assertEquals(0, GatedNodeHandler.completedCount.get());
            assertEquals(0, framework.applicationJobQueue().snapshot().permitsInUse());
            GatedNodeHandler.release.complete(null);
            assertEquals(3, GatedNodeHandler.threeCompleted.get(2, TimeUnit.SECONDS));
        } finally {
            GatedNodeHandler.release.complete(null);
            workers.drain();
        }
    }

    @Test
    void localNodeSendMapsMissingHandlerAndSealedAdmission() {
        MeshNodeRegistration missingMesh = new MeshNodeRegistration("missing");
        missingMesh.listen("inproc://mesh-local-node-missing");
        ZLinkMeshApplicationDispatcher missing = dispatcher(missingMesh);
        assertEquals(4, submitLocal(missing, "String", "missing"));

        MeshNodeRegistration sealedMesh = new MeshNodeRegistration("sealed");
        sealedMesh.listen("inproc://mesh-local-node-sealed");
        sealedMesh.addRouteSendHandler(GatedNodeHandler.class, String.class);
        ZLinkMeshDrainCoordinator drains = new ZLinkMeshDrainCoordinator(List.of("sealed"));
        drains.seal("sealed");
        ZLinkMeshApplicationDispatcher sealed =
                new ZLinkMeshApplicationDispatcher(
                        sealedMesh,
                        new ZLinkStringMessageSerializer(),
                        new ZLinkFrameworkRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        (token, parts) -> parts.forEach(Message::close),
                        drains);

        assertEquals(5, submitLocal(sealed, "String", "sealed"));
        assertFalse(GatedNodeHandler.started.isDone());
    }

    private static Integer submitLocal(
            ZLinkMeshApplicationDispatcher dispatcher, String packetName, String value) {
        return submitLocalAsync(dispatcher, packetName, value).toCompletableFuture().join();
    }

    @Test
    void localNodeSendFailureReportsDispatchError() throws Exception {
        assertNodeSendFailureReportsDispatchError(true);
    }

    @Test
    void receivedNodeSendFailureReportsDispatchError() throws Exception {
        assertNodeSendFailureReportsDispatchError(false);
    }

    private static void assertNodeSendFailureReportsDispatchError(boolean local) throws Exception {
        List<String> traces = new CopyOnWriteArrayList<>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler listener =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        traces.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.setLevel(Level.ALL);
        systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(listener);
        try (var scope = ZLinkFlowContext.enterOrCreate(null, ZLinkFlowOrigin.APPLICATION)) {
            String flowId = ZLinkFlowContext.current().flowId();
            MeshNodeRegistration mesh = new MeshNodeRegistration("game");
            mesh.listen("inproc://mesh-node-failure-trace");
            mesh.addRouteSendHandler(FailingNodeHandler.class, String.class);
            var framework = new ZLinkFrameworkRegistration();
            framework.dispatchOptions().messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var drains = new ZLinkMeshDrainCoordinator(List.of("game"));
            var dispatcher =
                    new ZLinkMeshApplicationDispatcher(
                            mesh,
                            new ZLinkStringMessageSerializer(),
                            framework,
                            ZLinkHandlerActivator.reflection(),
                            (token, parts) -> parts.forEach(Message::close),
                            drains);
            if (local) {
                assertEquals(0, submitLocal(dispatcher, "String", "failure"));
            } else {
                try (var legacy = record(RecordKind.NODE_SEND, null, "failure")) {
                    var header =
                            ZLinkChannelEnvelope.create(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    "game",
                                    "String",
                                    null,
                                    null,
                                    Map.of(),
                                    ZLinkFlowContext.current());
                    dispatcher.accept(
                            new ZLinkMeshDispatchRecord(
                                    legacy.owner(),
                                    legacy.receive(),
                                    List.of(
                                            ZLinkChannelEnvelope.encodeHeader(header),
                                            Message.from(
                                                    "failure".getBytes(StandardCharsets.UTF_8)))));
                }
            }
            drains.sealAndAwaitZero("game").toCompletableFuture().get(2, TimeUnit.SECONDS);
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            assertTrue(
                    traces.stream()
                            .anyMatch(
                                    trace ->
                                            trace.contains("event_id=zlink.dispatch_error")
                                                    && trace.contains("reason=handler_exception")
                                                    && trace.contains("surface=node")
                                                    && trace.contains("kind=send")
                                                    && trace.contains("flow=" + flowId)
                                                    && trace.contains(
                                                            "error_type=IllegalStateException")
                                                    && trace.contains(
                                                            "error_message=expected failure")));
        } finally {
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(listener);
            logger.setLevel(previousLevel);
        }
    }

    private static CompletionStage<Integer> submitLocalAsync(
            ZLinkMeshApplicationDispatcher dispatcher, String packetName, String value) {
        List<Message> parts =
                ZLinkChannelEnvelope.encode(
                        new ZLinkChannelEnvelope.Header(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                null,
                                packetName,
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        Message.from(value.getBytes(StandardCharsets.UTF_8)));
        try {
            return dispatcher.submitLocalNodeSend(
                    RoutingId.from("source-node"), MetadataFrame.getDefaultInstance(), parts);
        } finally {
            parts.forEach(Message::close);
        }
    }

    @Test
    void routeMeshHandlerContextReceivedAtIsTheDispatchRecordTime() throws Exception {
        MeshNodeRegistration mesh = new MeshNodeRegistration("game");
        mesh.listen("inproc://mesh-dispatch-received-at");
        mesh.addRouteSendHandler(ReceivedAtHandler.class, String.class);
        ZLinkMeshApplicationDispatcher dispatcher = dispatcher(mesh);
        ReceivedAtHandler.received = new CompletableFuture<>();

        Instant beforeRecord = Instant.now();
        var record = record(RecordKind.NODE_SEND, null, "received-at");
        Instant afterRecord = Instant.now();
        // The record waits (for the executor queue, in production) before its handler runs.
        Thread.sleep(300);
        Instant submitted = Instant.now();
        dispatcher.accept(record);

        Instant receivedAt = ReceivedAtHandler.received.get(2, TimeUnit.SECONDS);
        assertFalse(receivedAt.isBefore(beforeRecord), "receivedAt is not earlier than the record");
        assertFalse(
                receivedAt.isAfter(afterRecord),
                "receivedAt is the time the record was received, not the time its handler ran: "
                        + receivedAt
                        + " > "
                        + afterRecord);
        assertTrue(receivedAt.isBefore(submitted));
    }

    private static ZLinkMeshApplicationDispatcher dispatcher(MeshNodeRegistration mesh) {
        return new ZLinkMeshApplicationDispatcher(
                mesh,
                new ZLinkStringMessageSerializer(),
                new ZLinkFrameworkRegistration(),
                ZLinkHandlerActivator.reflection(),
                (token, parts) -> {
                    throw new AssertionError("send dispatch must not reply");
                });
    }

    private static ZLinkMeshDispatchRecord record(
            RecordKind kind, String channelName, String value) {
        return record(kind, channelName, value, Map.of());
    }

    private static ZLinkMeshDispatchRecord record(
            RecordKind kind, String channelName, String value, Map<String, String> metadata) {
        return record(kind, channelName, value, metadata, null, null);
    }

    private static ZLinkMeshDispatchRecord record(
            RecordKind kind,
            String channelName,
            String value,
            Map<String, String> metadata,
            String contentType,
            Consumer<List<Message>> reply) {
        return record(kind, channelName, value, metadata, contentType, reply, () -> {});
    }

    private static ZLinkMeshDispatchRecord record(
            RecordKind kind,
            String channelName,
            String value,
            Map<String, String> metadata,
            String contentType,
            Consumer<List<Message>> reply,
            Runnable terminalRelease) {

        RoutingId source = RoutingId.from("source-node");
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        kind,
                        1,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        channelName,
                        null,
                        contentType,
                        0,
                        0,
                        0,
                        2);
        int headerKind =
                kind == RecordKind.CHANNEL_REQUEST
                        ? ZLinkChannelEnvelope.KIND_REQUEST
                        : ZLinkChannelEnvelope.KIND_COMMAND;
        var header =
                new ZLinkChannelEnvelope.Header(
                        headerKind,
                        channelName,
                        "String",
                        contentType == null
                                ? ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE
                                : contentType,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        metadata,
                        null,
                        null);
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                ZLinkChannelEnvelope.encode(
                        header, Message.from(value.getBytes(StandardCharsets.UTF_8))),
                reply,
                terminalRelease,
                ZLinkApplicationMetadata.copyOf(metadata).frame());
    }

    private static ZLinkMeshDispatchRecord recordWithReplyToken(
            RecordKind kind,
            String value,
            systems.zlink.framework.runtime.internal.binding.spot.ReplyToken token,
            Runnable terminalRelease) {
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        kind,
                        1,
                        RoutingId.from("source-node"),
                        null,
                        null,
                        null,
                        null,
                        token,
                        null,
                        null,
                        null,
                        null,
                        0,
                        0,
                        0,
                        2);
        var header =
                new ZLinkChannelEnvelope.Header(
                        kind == RecordKind.NODE_REQUEST
                                ? ZLinkChannelEnvelope.KIND_REQUEST
                                : ZLinkChannelEnvelope.KIND_COMMAND,
                        null,
                        "String",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        Map.of(),
                        null,
                        null);
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                ZLinkChannelEnvelope.encode(
                        header, Message.from(value.getBytes(StandardCharsets.UTF_8))),
                null,
                terminalRelease,
                ZLinkApplicationMetadata.copyOf(Map.of()).frame());
    }

    private static ZLinkMeshDispatchRecord recordWithWireContentType(
            String value, String contentType) {
        RoutingId source = RoutingId.from("source-node");
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        RecordKind.NODE_SEND,
                        1,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        null,
                        0,
                        0,
                        0,
                        2);
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                ZLinkChannelEnvelope.encode(
                        new ZLinkChannelEnvelope.Header(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                null,
                                "String",
                                contentType,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        Message.from(value.getBytes(StandardCharsets.UTF_8))),
                null);
    }

    private static ZLinkMeshDispatchRecord recordWithFrameMetadata(
            RecordKind kind, String channelName, String value, Map<String, String> metadata) {
        RoutingId source = RoutingId.from("source-node");
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        kind,
                        1,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        channelName,
                        null,
                        null,
                        0,
                        0,
                        0,
                        2);
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                ZLinkChannelEnvelope.encode(
                        new ZLinkChannelEnvelope.Header(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                channelName,
                                "String",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                Map.of(),
                                null,
                                null),
                        Message.from(value.getBytes(StandardCharsets.UTF_8))),
                null,
                () -> {},
                ZLinkApplicationMetadata.copyOf(metadata).frame());
    }

    private static ZLinkMeshDispatchRecord recordWithFlow() {
        RoutingId source = RoutingId.from("source-node");
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        RecordKind.CHANNEL_REQUEST,
                        1,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        "flow-profile",
                        null,
                        "application/json",
                        0,
                        0,
                        0,
                        2);
        ZLinkChannelEnvelope.Header header =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "flow-profile",
                        "String",
                        "application/json",
                        null,
                        Map.of(),
                        new ZLinkFlowContext.State(FLOW_ID, ZLinkFlowOrigin.APPLICATION, null));
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                List.of(
                        ZLinkChannelEnvelope.encodeHeader(header),
                        Message.from("request".getBytes(StandardCharsets.UTF_8))),
                ignored -> {});
    }

    private static ZLinkMeshDispatchRecord recordWithMalformedFlow(
            MalformedFlow malformed, Consumer<List<Message>> reply) {
        RoutingId source = RoutingId.from("source-node");
        ReadyRecord owner = new ReadyRecord(OwnerKind.NODE, 1, null, null);
        ReceiveRecord receive =
                new ReceiveRecord(
                        RecordKind.CHANNEL_REQUEST,
                        1,
                        source,
                        null,
                        null,
                        null,
                        null,
                        null,
                        "flow-profile",
                        null,
                        "application/json",
                        0,
                        0,
                        0,
                        2);
        byte[] header =
                zlink.framework.channel.v1.ChannelHeaderV1.ChannelHeader.newBuilder()
                        .setKindValue(1)
                        .setChannelName("flow-profile")
                        .setMessageName("String")
                        .setContentType("application/json")
                        .setCorrelationId(malformed.correlationId)
                        .setFlowId(malformed.flowId)
                        .setFlowOriginValue(malformed.flowOrigin)
                        .build()
                        .toByteArray();
        return new ZLinkMeshDispatchRecord(
                owner,
                receive,
                List.of(
                        Message.from(header),
                        Message.from("request".getBytes(StandardCharsets.UTF_8))),
                reply);
    }

    private record MalformedFlow(String flowId, int flowOrigin, String correlationId) {}

    private record ErrorReply(ZLinkFrameworkErrorKind kind, String correlationId) {}

    public static final class ReceivedAtHandler implements ZLinkRouteSendHandler<String> {
        private static CompletableFuture<Instant> received;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            received.complete(context.receivedAt());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class NodeHandler implements ZLinkRouteSendHandler<String> {
        private static CompletableFuture<String> received;
        private static CompletableFuture<Map<String, String>> metadata;
        private static CompletableFuture<String> contentType;

        public NodeHandler() {}

        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            received.complete(message + "@" + context.sourceNodeRid());
            metadata.complete(context.metadata());
            contentType.complete(context.contentType().orElse(null));
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class BlockingMeshHandler implements ZLinkSendHandler<String> {
        private static CountDownLatch firstStarted;
        private static CountDownLatch firstRelease;
        private static CountDownLatch targetStarted;
        private static CountDownLatch targetRelease;
        private static AtomicReference<String> targetThread;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            if (message.equals("first")) {
                CountDownLatch started = firstStarted;
                CountDownLatch release = firstRelease;
                started.countDown();
                awaitLatch(release);
            } else if (message.equals("target")) {
                AtomicReference<String> thread = targetThread;
                CountDownLatch started = targetStarted;
                CountDownLatch release = targetRelease;
                thread.set(Thread.currentThread().getName());
                started.countDown();
                awaitLatch(release);
            }
            return CompletableFuture.completedFuture(null);
        }

        private static void awaitLatch(CountDownLatch latch) {
            try {
                latch.await();
            } catch (InterruptedException failure) {
                Thread.currentThread().interrupt();
                throw new IllegalStateException("handler latch was interrupted", failure);
            }
        }
    }

    public static final class ProtocolRequestHandler
            implements ZLinkRouteRequestHandler<String, String> {
        private static CompletableFuture<String> received = new CompletableFuture<>();

        @Override
        public CompletionStage<String> handle(String message, ZLinkRouteMessageContext context) {
            received.complete(message);
            return CompletableFuture.completedFuture("reply");
        }
    }

    public static final class FlowChannelRequestHandler
            implements ZLinkRequestHandler<String, String> {
        private static CompletableFuture<String> received;
        private static CompletableFuture<Void> release = CompletableFuture.completedFuture(null);

        @Override
        public CompletionStage<String> handle(String message, ZLinkMessageContext context) {
            received.complete(message);
            return release.thenApply(ignored -> "reply");
        }
    }

    public static final class GatedNodeHandler implements ZLinkRouteSendHandler<String> {
        private static CompletableFuture<String> started;
        private static CompletableFuture<Void> release;
        private static AtomicInteger completedCount;
        private static CompletableFuture<Integer> completed;
        private static CompletableFuture<Integer> threeCompleted;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            started.complete(message + "@" + context.sourceNodeRid());
            return release.whenComplete(
                    (ignored, error) -> {
                        int count = completedCount.incrementAndGet();
                        completed.complete(count);
                        if (count == 3) {
                            threeCompleted.complete(count);
                        }
                    });
        }
    }

    public static final class FailingNodeHandler implements ZLinkRouteSendHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            throw new IllegalStateException("expected failure");
        }
    }

    public static final class ChannelHandler implements ZLinkSendHandler<String> {
        private static CompletableFuture<String> received;
        private static CompletableFuture<Map<String, String>> metadata;

        public ChannelHandler() {}

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            received.complete(message + "@" + context.channelName().orElse(""));
            metadata.complete(context.metadata());
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class ChannelRouteHandler implements ZLinkRouteSendHandler<String> {
        private static CompletableFuture<String> received;
        private static CompletableFuture<Map<String, String>> metadata;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            received.complete(
                    message
                            + "@"
                            + context.sourceNodeRid()
                            + "@"
                            + context.channelName().orElse(""));
            metadata.complete(context.metadata());
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkHandlerGroup("ops")
    public static final class ScannedChannelRouteHandler implements ZLinkRouteSendHandler<String> {
        private static CompletableFuture<String> received;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkRouteMessageContext context) {
            received.complete(
                    message
                            + "@"
                            + context.sourceNodeRid()
                            + "@"
                            + context.channelName().orElse(""));
            return CompletableFuture.completedFuture(null);
        }
    }

    @ZLinkHandlerGroup("play")
    public static final class ScannedChannelHandler implements ZLinkSendHandler<String> {
        private static CompletableFuture<String> received;

        public ScannedChannelHandler() {}

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            received.complete(message + "@" + context.channelName().orElse(""));
            return CompletableFuture.completedFuture(null);
        }
    }
}
