package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;

import com.fasterxml.jackson.databind.ObjectMapper;

import org.junit.jupiter.api.RepeatedTest;
import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkMeshNodeObjectRole;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerEntry;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;
import systems.zlink.framework.runtime.internal.binding.spot.RecordKind;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectPeer;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkControlWireTestDecoder;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec.CanonicalRelocationPacket;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceMessageFollowWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRelocationWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.internal.transport.ZLinkEndpointNotation;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.testfixtures.ZLinkWireFiles;

import zlink.framework.service.v1.ServiceWireV1;
import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.HexFormat;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;
import java.util.logging.SimpleFormatter;

final class ZLinkJavaRawMeshNodeM6ATest {
    @RepeatedTest(20)
    void nodeRequestKeepsMultipartViewUntilDispatchRelease() throws Exception {
        String endpoint = "inproc://request-view-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("request-view-source");
        RoutingId targetRid = RoutingId.from("request-view-target");
        var received = new CompletableFuture<ZLinkMeshDispatchRecord>();
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind(endpoint + "-source");
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.startDispatch(received::complete);
            source.start();
            target.start();
            long intent = source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);
            try (Message packet = Message.from("request.view");
                    Message payload = Message.from(new byte[] {1, 2, 3})) {
                var requested =
                        source.spotNode()
                                .requestToNode(
                                        targetRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(2),
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture();
                try (var record = received.get(2, TimeUnit.SECONDS)) {
                    long repeatedIntent = source.connectPeer(endpoint, targetRid);
                    assertTrue(record.parts() instanceof ZLinkFrameworkMultipartView);
                    assertEquals("request.view", record.parts().getFirst().toUtf8String());
                    assertArrayEquals(new byte[] {1, 2, 3}, record.parts().get(1).toByteArray());
                    try (Message reply = Message.from("reply")) {
                        record.reply(List.of(reply));
                    }
                    try (var result = requested.get(2, TimeUnit.SECONDS)) {
                        assertEquals(ZLinkBackendRequestResult.OK, result.result());
                        assertEquals("reply", result.parts().getFirst().toUtf8String());
                        assertEquals(intent, repeatedIntent);
                    }
                }
            }
        }
    }

    @Test
    void localActorJournalHasNoRecordWithoutBindingIdentityOrAuthority() {
        // The encoder does not classify; the dispatch caller classifies the empty record.
        try (Context context = Zlink.createContext();
                ZLinkJavaRawMeshNode node = new ZLinkJavaRawMeshNode(context, "mesh")) {
            node.setRoutingId(RoutingId.from("actor-owner"));
            RoutingId owner = node.routingId();
            RoutingId session = RoutingId.from("session-a");
            ZLinkBackendActorRef actor = new ZLinkBackendActorRef(owner, "actor-a", 7);
            assertNull(
                    node.encodeLocalActorAccepted(
                            actor,
                            owner,
                            session,
                            0,
                            0,
                            0,
                            "Send",
                            "application/octet-stream",
                            java.util.Map.of(),
                            new byte[0]));
            assertNull(
                    node.encodeLocalActorAccepted(
                            actor,
                            owner,
                            session,
                            1,
                            1,
                            0,
                            "Send",
                            "application/octet-stream",
                            java.util.Map.of(),
                            new byte[0]));
        }
    }

    @Test
    void oneWayAdapterClassifiesNativeSubmitRejection() {
        for (var rejected :
                List.of(
                        systems.zlink.contracts.sockets.SubmitResult.BACKPRESSURED,
                        systems.zlink.contracts.sockets.SubmitResult.NOT_ADMITTED,
                        systems.zlink.contracts.sockets.SubmitResult.NOT_CONNECTED)) {
            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    ZLinkOneWayCalls.adaptOneWay(
                                                    CompletableFuture.failedFuture(
                                                            new systems.zlink.contracts.errors
                                                                    .ZlinkSubmitException(
                                                                    rejected)))
                                            .toCompletableFuture()
                                            .get());
            assertTrue(
                    failure.getCause()
                            instanceof systems.zlink.framework.errors.ZLinkFrameworkException);
            var framework =
                    (systems.zlink.framework.errors.ZLinkFrameworkException) failure.getCause();
            // 01-execution/01-submit-and-completion.ko.md:222: typed NOT_ADMITTED maps to Rejected.
            assertEquals(
                    rejected == systems.zlink.contracts.sockets.SubmitResult.NOT_CONNECTED
                                    || rejected == SubmitResult.BACKPRESSURED
                            ? systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE
                            : rejected == SubmitResult.NOT_ADMITTED
                                    ? systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                            .REJECTED
                                    : systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                            .DEADLINE_EXCEEDED,
                    framework.kind());
        }
    }

    @Test
    void oneWayAdapterPreservesTypedRejectionAcrossErrnos() {
        // 01-execution/01-submit-and-completion.ko.md:222: NOT_ADMITTED maps to Rejected; errno is
        // binding-owned.
        var routeLoss =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                ZLinkOneWayCalls.adaptOneWay(
                                                CompletableFuture.failedFuture(
                                                        new systems.zlink.contracts.errors
                                                                .ZlinkSubmitException(
                                                                SubmitResult.NOT_ADMITTED, 113)))
                                        .toCompletableFuture()
                                        .get());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                ((systems.zlink.framework.errors.ZLinkFrameworkException) routeLoss.getCause())
                        .kind());

        var admissionTimeout =
                assertThrows(
                        ExecutionException.class,
                        () ->
                                ZLinkOneWayCalls.adaptOneWay(
                                                CompletableFuture.failedFuture(
                                                        new systems.zlink.contracts.errors
                                                                .ZlinkSubmitException(
                                                                SubmitResult.NOT_ADMITTED, 110)))
                                        .toCompletableFuture()
                                        .get());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.REJECTED,
                ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                admissionTimeout.getCause())
                        .kind());
    }

    /**
     * Deadline of a request that gets no reply. The test receives every request first and only then
     * waits for all of their deadlines together.
     */
    private static final Duration UNANSWERED_REQUEST = Duration.ofSeconds(1);

    @Test
    void decodeFailureRepliesOnlyWithCompleteCorrelationAndRequestToken() throws Exception {
        RoutingId peerRid = RoutingId.from("decode-source");
        RoutingId localRid = RoutingId.from("decode-target");
        var protocolErrors = new AtomicInteger();
        var lastProtocolError = new AtomicReference<LogRecord>();
        var formatter = new SimpleFormatter();
        var decodeDrops = new AtomicInteger();
        Logger logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        Handler diagnostics =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage()
                                .startsWith("ProtocolError: rejected service record")) {
                            lastProtocolError.set(record);
                            protocolErrors.incrementAndGet();
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        var flowLogger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        var previousFlowLevel = flowLogger.getLevel();
        var sealErrors = new java.util.concurrent.CopyOnWriteArrayList<String>();
        Handler trace =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        var message = record.getMessage();
                        if (message.contains("event_id=zlink.dispatch_error")
                                && message.contains("source_rid=decode-source")) {
                            sealErrors.add(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        flowLogger.setLevel(Level.ALL);
        flowLogger.addHandler(trace);
        logger.addHandler(diagnostics);
        try (var metrics =
                        systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics
                                .install(
                                        new systems.zlink.framework.runtime.internal.metrics
                                                .ZLinkRuntimeMetrics.Sink() {
                                            @Override
                                            public void increment(
                                                    String name,
                                                    java.util.Map<String, String> tags) {
                                                if (name.equals("zlink.mesh_node.messages.dropped")
                                                        && "decode_error"
                                                                .equals(tags.get("reason"))) {
                                                    decodeDrops.incrementAndGet();
                                                }
                                            }
                                        });
                var context = Zlink.createContext();
                var peerPort = new ZLinkJavaRawServicePort(context)) {
            var port = new ZLinkJavaRawServicePort(context);
            var router = port.openRouter(localRid, true);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            descriptor(localRid),
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var dispatched = new AtomicInteger();
                node.startDispatch(
                        record -> {
                            dispatched.incrementAndGet();
                            record.close();
                        });
                var peer = peerPort.openRouter(peerRid);
                peerPort.ensureReceivePollerRegistered(peer);
                peer.options().probe(true);
                String endpoint = "inproc://decode-failure-" + java.util.UUID.randomUUID();
                router.bind(endpoint);
                peer.connect(endpoint);
                var unanswered = new java.util.ArrayList<CompletableFuture<?>>();
                unanswered.add(
                        peerPort.request(
                                        peer,
                                        localRid,
                                        List.of(malformedRequest(17, Long.MAX_VALUE)),
                                        UNANSWERED_REQUEST,
                                        null)
                                .toCompletableFuture());
                node.dispatch(receiveDecodeRecord(port, router));
                admitPeer(node, port, router, peerPort, peer, descriptor(peerRid));
                assertEquals(1, node.status().admittedPeerCount());
                for (int command : new int[] {17, 19, 22, 25, 28}) {
                    for (boolean extraFrame : new boolean[] {false, true}) {
                        for (long correlation : new long[] {-1L, Long.MAX_VALUE}) {
                            byte[] malformed = malformedRequest(command, correlation);
                            var frames =
                                    extraFrame
                                            ? List.of(malformed, new byte[] {1}, new byte[] {2})
                                            : List.of(malformed);
                            var response =
                                    peerPort.request(
                                                    peer,
                                                    localRid,
                                                    frames,
                                                    correlation < 0 || extraFrame
                                                            ? UNANSWERED_REQUEST
                                                            : Duration.ofSeconds(2),
                                                    null)
                                            .toCompletableFuture();
                            var incoming = receiveDecodeRecord(port, router);
                            assertEquals(
                                    command,
                                    ZLinkJavaRawMeshNodeTesting.observedCommand(
                                            incoming.frames().getFirst()));
                            assertNotNull(incoming.requestSequence());
                            assertEquals(
                                    Long.parseUnsignedLong(
                                            topology.peerFromOwner(peerRid)
                                                    .orElseThrow()
                                                    .connectionId(),
                                            16),
                                    incoming.routeGeneration());
                            ZLinkTelemetryTestFence.awaitIdle();
                            int beforeMalformed = protocolErrors.get();
                            node.dispatch(incoming);
                            ZLinkTelemetryTestFence.awaitIdle();
                            assertEquals(beforeMalformed + 1, protocolErrors.get());
                            if (correlation < 0 || extraFrame) {
                                unanswered.add(response);
                            } else {
                                awaitDecodeCompletion(peerPort, peer, response);
                                var reply =
                                        ZLinkJavaRawMeshNodeTesting.record(
                                                        response.get().getFirst())
                                                .getReply();
                                assertEquals(correlation, reply.getCorrelation());
                                assertEquals(104, reply.getTerminalResultValue() - 1);
                                assertEquals(
                                        FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                                        reply.getFailureCodeValue());
                            }
                        }
                        byte[] head = malformedRequest(command, Long.MAX_VALUE);
                        byte[] truncated = java.util.Arrays.copyOf(head, head.length - 1);
                        unanswered.add(
                                peerPort.request(
                                                peer,
                                                localRid,
                                                List.of(truncated),
                                                UNANSWERED_REQUEST,
                                                null)
                                        .toCompletableFuture());
                        ZLinkTelemetryTestFence.awaitIdle();
                        int beforeTruncated = protocolErrors.get();
                        int dropsBeforeTruncated = decodeDrops.get();
                        node.dispatch(receiveDecodeRecord(port, router));
                        ZLinkTelemetryTestFence.awaitIdle();
                        assertEquals(beforeTruncated + 1, protocolErrors.get());
                        assertEquals(dropsBeforeTruncated + 1, decodeDrops.get());
                        peerPort.send(peer, localRid, List.of(head))
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS);
                        ZLinkTelemetryTestFence.awaitIdle();
                        int beforeOneWay = protocolErrors.get();
                        int dropsBeforeOneWay = decodeDrops.get();
                        node.dispatch(receiveDecodeRecord(port, router));
                        ZLinkTelemetryTestFence.awaitIdle();
                        assertEquals(beforeOneWay + 1, protocolErrors.get());
                        assertEquals(
                                "ProtocolError: rejected service record from decode-source",
                                formatter.formatMessage(lastProtocolError.get()));
                        assertEquals(dropsBeforeOneWay + 1, decodeDrops.get());
                    }
                }
                // Protobuf fixture for reserved command 37 with a valid former ActorJoined body.
                byte[] reserved =
                        java.util.HexFormat.of().parseHex("aa020c0a0161100122017328013001");
                byte[] unknown = java.util.HexFormat.of().parseHex("c20300");
                for (byte[] frame :
                        List.of(
                                ZLinkWireFiles.serviceRecord(reserved),
                                ZLinkWireFiles.serviceRecord(unknown))) {
                    peerPort.send(peer, localRid, List.of(frame))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                    ZLinkTelemetryTestFence.awaitIdle();
                    int beforeUnknown = protocolErrors.get();
                    int dropsBeforeUnknown = decodeDrops.get();
                    node.dispatch(receiveDecodeRecord(port, router));
                    ZLinkTelemetryTestFence.awaitIdle();
                    assertEquals(beforeUnknown + 1, protocolErrors.get());
                    assertEquals(dropsBeforeUnknown + 1, decodeDrops.get());
                }
                byte[] malformedPrepare = HexFormat.of().parseHex("c20200");
                AtomicInteger prepareCalls = new AtomicInteger();
                node.setCanonicalRelocationControlHandler(
                        ZLinkJavaRawMeshNodeTesting.prepareHandler(
                                (source, sequence, prepare) -> {
                                    prepareCalls.incrementAndGet();
                                    return CompletableFuture.failedFuture(
                                            new AssertionError(
                                                    "malformed PREPARE reached the transition"
                                                            + " owner"));
                                }));
                unanswered.add(
                        peerPort.request(
                                        peer,
                                        localRid,
                                        List.of(ZLinkWireFiles.serviceRecord(malformedPrepare)),
                                        UNANSWERED_REQUEST,
                                        null)
                                .toCompletableFuture());
                ZLinkTelemetryTestFence.awaitIdle();
                int beforePrepare = protocolErrors.get();
                int dropsBeforePrepare = decodeDrops.get();
                node.dispatch(receiveDecodeRecord(port, router));
                ZLinkTelemetryTestFence.awaitIdle();
                assertEquals(beforePrepare + 1, protocolErrors.get());
                assertEquals(dropsBeforePrepare + 1, decodeDrops.get());
                assertEquals(0, prepareCalls.get());

                byte[] invalidSeal = HexFormat.of().parseHex("d20200");
                var options = new ZLinkDispatchOptionsRegistration();
                options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
                node.setDispatchErrorReporter(
                        new ZLinkDispatchErrorReporter(
                                options, ZLinkHandlerActivator.reflection(), Runnable::run));
                node.setSessionRelocationSealHandler(
                        (receivingNode, source, seal) -> {
                            throw new AssertionError("malformed seal must be dropped at ingress");
                        });
                peerPort.send(peer, localRid, List.of(ZLinkWireFiles.serviceRecord(invalidSeal)))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                ZLinkTelemetryTestFence.awaitIdle();
                int beforeSeal = protocolErrors.get();
                int dropsBeforeSeal = decodeDrops.get();
                node.dispatch(receiveDecodeRecord(port, router));
                ZLinkTelemetryTestFence.awaitIdle();
                assertEquals(beforeSeal + 1, protocolErrors.get());
                assertEquals(dropsBeforeSeal + 1, decodeDrops.get());
                assertEquals(1, sealErrors.size());
                assertTrue(sealErrors.getFirst().contains("outcome=failed"));
                assertTrue(sealErrors.getFirst().contains("reason=invalid_frame"));
                assertTrue(sealErrors.getFirst().contains("action=drop"));

                for (var response : unanswered) {
                    awaitDecodeCompletion(peerPort, peer, response);
                    assertDecodeDeadline(response);
                }
                assertEquals(0, dispatched.get());
            }
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            flowLogger.removeHandler(trace);
            flowLogger.setLevel(previousFlowLevel);
            logger.removeHandler(diagnostics);
        }
    }

    @Test
    void malformedRequestReleasesPermitBeforeReplyOnRealMeshNodes() throws Exception {
        var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1));
        String suffix = Long.toString(System.nanoTime());
        RoutingId sourceRid = RoutingId.from("decode-permit-source");
        RoutingId targetRid = RoutingId.from("decode-permit-target");
        try (queue;
                var context = Zlink.createContext();
                var source = meshNode(context);
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setApplicationJobQueue(queue);
            source.setRoutingId(sourceRid);
            target.setRoutingId(targetRid);
            source.setBind("inproc://decode-permit-source-" + suffix);
            target.setBind("inproc://decode-permit-target-" + suffix);
            target.startDispatch(ZLinkMeshDispatchRecord::close);
            source.start();
            target.start();
            source.connectPeer("inproc://decode-permit-target-" + suffix, targetRid);
            target.connectPeer("inproc://decode-permit-source-" + suffix, sourceRid);
            awaitAdmitted(source);
            awaitAdmitted(target);

            var atReply = new AtomicReference<Long>();
            var replied = new java.util.concurrent.CountDownLatch(1);
            try (var observer =
                    new ZLinkJavaRawMeshNodeTestAccess.ReplyObserver(
                            target,
                            () -> {
                                atReply.set(queue.snapshot().permitsInUse());
                                replied.countDown();
                            })) {
                var replyFrames =
                        source.port
                                .request(
                                        source.router,
                                        targetRid,
                                        List.of(malformedRequest(17, Long.MAX_VALUE)),
                                        Duration.ofSeconds(2),
                                        null)
                                .toCompletableFuture()
                                .get(3, TimeUnit.SECONDS);
                assertTrue(replied.await(2, TimeUnit.SECONDS));
                assertEquals(0L, atReply.get());
                var decoded = ZLinkJavaRawMeshNodeTesting.record(replyFrames.getFirst()).getReply();
                assertEquals(Long.MAX_VALUE, decoded.getCorrelation());
                assertEquals(
                        FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                        decoded.getFailureCodeValue());
                assertEquals(0L, queue.snapshot().permitsInUse());
            }
        }
    }

    @Test
    void remoteSpotAndActorFailuresReleasePermitBeforeReplyOnRealMeshNodes() throws Exception {
        var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1));
        String suffix = Long.toString(System.nanoTime());
        String sourceEndpoint = "inproc://route-reply-source-" + suffix;
        String targetEndpoint = "inproc://route-reply-target-" + suffix;
        RoutingId sourceRid = RoutingId.from("route-reply-source");
        RoutingId targetRid = RoutingId.from("route-reply-target");
        var rejectSourceAuthority = new AtomicBoolean();
        try (queue;
                var context = Zlink.createContext();
                var source = meshNode(context);
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setApplicationJobQueue(queue);
            source.setRoutingId(sourceRid);
            target.setRoutingId(targetRid);
            source.setBind(sourceEndpoint);
            target.setBind(targetEndpoint);
            ZLinkInternalMeshNode.PeerAuthorityResolver authorityResolver =
                    (meshName, candidateRid, candidateGeneration) ->
                            CompletableFuture.completedFuture(
                                    rejectSourceAuthority.get() && candidateRid.equals(sourceRid)
                                            ? Optional.empty()
                                            : Optional.of(
                                                    new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                            candidateRid,
                                                            candidateGeneration,
                                                            "owner-" + candidateRid,
                                                            1)));
            source.setPeerAuthorityResolver(authorityResolver);
            target.setPeerAuthorityResolver(authorityResolver);
            var missingSpotAdmission = new AtomicInteger();
            ((ZLinkJavaRawSpotNode) target.spotNode())
                    .setSpotAdmissionResolver(
                            (spotId, generation, instanceIntent, activationPresent, route) -> {
                                if (!spotId.equals("missing-spot")) {
                                    return CompletableFuture.completedFuture(null);
                                }
                                missingSpotAdmission.incrementAndGet();
                                return CompletableFuture.completedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.NOT_FOUND,
                                                "missing target Spot"));
                            });
            target.startDispatch(ZLinkMeshDispatchRecord::close);
            source.start();
            target.start();
            source.refreshLocalAuthorityFence().toCompletableFuture().join();
            target.refreshLocalAuthorityFence().toCompletableFuture().join();
            source.connectPeer(targetEndpoint, targetRid);
            target.connectPeer(sourceEndpoint, sourceRid);
            awaitAdmitted(source);
            awaitAdmitted(target);
            long lifecycle = target.status().lifecycleGeneration();
            var atReplies = new java.util.concurrent.CopyOnWriteArrayList<Long>();
            try (var observer =
                    new ZLinkJavaRawMeshNodeTestAccess.ReplyObserver(
                            target, () -> atReplies.add(queue.snapshot().permitsInUse()))) {
                List<RouteReplyExpectation> requests =
                        List.of(
                                new RouteReplyExpectation(
                                        spotRequest(
                                                901,
                                                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                                        "generation-mismatch",
                                                        1,
                                                        targetRid,
                                                        lifecycle + 1,
                                                        1,
                                                        1)),
                                        null,
                                        RequestResult.NOT_FOUND,
                                        FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE,
                                        false),
                                new RouteReplyExpectation(
                                        spotRequest(
                                                902,
                                                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                                        "missing-spot",
                                                        1,
                                                        targetRid,
                                                        lifecycle,
                                                        1,
                                                        1)),
                                        null,
                                        RequestResult.NOT_FOUND,
                                        FRAMEWORK_ERROR_CODE_REQUEST_TARGET_NOT_FOUND_VALUE,
                                        false),
                                new RouteReplyExpectation(
                                        actorRequest(
                                                903,
                                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                        new ZLinkBackendActorRef(
                                                                targetRid, "missing-actor", 1),
                                                        lifecycle,
                                                        1,
                                                        1)),
                                        null,
                                        RequestResult.NOT_FOUND,
                                        FRAMEWORK_ERROR_CODE_ACTOR_ROUTE_NOT_FOUND_VALUE,
                                        false),
                                new RouteReplyExpectation(
                                        spotRequest(
                                                904,
                                                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                                        "authority-rejected",
                                                        1,
                                                        targetRid,
                                                        lifecycle,
                                                        1,
                                                        1)),
                                        null,
                                        RequestResult.INTERNAL_ERROR,
                                        FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                                        true),
                                new RouteReplyExpectation(
                                        spotRequest(
                                                905,
                                                new ZLinkServiceM6BWireCodec.SpotRouteFence(
                                                        "spot-payload-decode",
                                                        1,
                                                        targetRid,
                                                        lifecycle,
                                                        1,
                                                        1)),
                                        new byte[] {0},
                                        RequestResult.PROTOCOL_ERROR,
                                        FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE,
                                        false),
                                new RouteReplyExpectation(
                                        actorRequest(
                                                906,
                                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                                        new ZLinkBackendActorRef(
                                                                targetRid,
                                                                "actor-payload-decode",
                                                                1),
                                                        lifecycle,
                                                        1,
                                                        1)),
                                        new byte[] {0},
                                        RequestResult.PROTOCOL_ERROR,
                                        FRAMEWORK_ERROR_CODE_PAYLOAD_DECODE_FAILED_VALUE,
                                        false));
                for (int index = 0; index < requests.size(); index++) {
                    RouteReplyExpectation expected = requests.get(index);
                    rejectSourceAuthority.set(expected.rejectAuthority());
                    int previousReplies = atReplies.size();
                    List<byte[]> frames;
                    if (expected.payload() != null) {
                        frames =
                                ZLinkRouteMeshApplicationWire.bytes(
                                        expected.record(), expected.payload());
                    } else {
                        try (Message packet = Message.from("Probe");
                                Message payload = Message.from(new byte[] {1})) {
                            frames =
                                    ZLinkRouteMeshApplicationWire.bytes(
                                            expected.record(), List.of(packet, payload));
                        }
                    }
                    var reply =
                            source.port
                                    .request(
                                            source.router,
                                            targetRid,
                                            frames,
                                            Duration.ofSeconds(2),
                                            null)
                                    .toCompletableFuture()
                                    .get(3, TimeUnit.SECONDS);
                    assertTrue(atReplies.size() > previousReplies, "request " + index + " replied");
                    assertEquals(
                            0L, atReplies.getLast(), "request " + index + " released its permit");
                    assertEquals(0L, queue.snapshot().permitsInUse());
                    var decoded = ZLinkJavaRawMeshNodeTesting.record(reply.getFirst()).getReply();
                    assertNotNull(decoded);
                    assertEquals(
                            expected.result().value(),
                            decoded.getTerminalResultValue() - 1,
                            "request " + index + " terminal result");
                    assertEquals(
                            expected.failureCode(),
                            decoded.getFailureCodeValue(),
                            "request " + index + " failure code");
                }
                assertEquals(1, missingSpotAdmission.get());
            }
        }
    }

    private static ServiceRecord spotRequest(
            long correlation, ZLinkServiceM6BWireCodec.SpotRouteFence target) {
        return ZLinkRouteMeshApplicationWire.spot(
                new ZLinkServiceM6BWireCodec.SpotMessage(true, correlation, "source", target));
    }

    @Test
    void actorRequestPreservesDeadlineAcrossRelay() {
        var target =
                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                        new ZLinkBackendActorRef(RoutingId.from("target"), "alice", 1), 1, 1, 1);
        var request = actorRequest(7, target);
        assertNull(ZLinkRouteMeshApplicationWire.actor(request).deadlineUnixMs());
        var body = request.getActorRequest().toBuilder();
        var received =
                ZLinkRouteMeshApplicationWire.actor(
                        request.toBuilder().setActorRequest(body.setDeadlineUnixMs(5000)).build());
        var forwarded =
                ZLinkRouteMeshApplicationWire.actor(received, MetadataFrame.getDefaultInstance());
        assertEquals(5000L, forwarded.getActorRequest().getDeadlineUnixMs());
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkRouteMeshApplicationWire.actor(
                                request.toBuilder()
                                        .setActorRequest(body.setDeadlineUnixMs(0))
                                        .build()));
    }

    private static ServiceRecord actorRequest(
            long correlation, ZLinkServiceM6BWireCodec.ActorRouteFence target) {
        return ZLinkRouteMeshApplicationWire.actor(
                new ZLinkServiceM6BWireCodec.ActorMessage(true, correlation, 1, 1, 0, null, target),
                MetadataFrame.getDefaultInstance());
    }

    private record RouteReplyExpectation(
            ServiceRecord record,
            byte[] payload,
            RequestResult result,
            int failureCode,
            boolean rejectAuthority) {}

    private static byte[] malformedRequest(int command, long correlation) {
        var record = ServiceWireV1.ServiceRecord.newBuilder();
        switch (command) {
            case 17 ->
                    record.setNodeRequest(
                            ServiceWireV1.NodeRequest.newBuilder().setCorrelation(correlation));
            case 19 ->
                    record.setChannelRequest(
                            ServiceWireV1.ChannelRequest.newBuilder().setCorrelation(correlation));
            case 22 ->
                    record.setSpotRequest(
                            ServiceWireV1.SpotRequest.newBuilder().setCorrelation(correlation));
            case 25 ->
                    record.setActorRequest(
                            ServiceWireV1.ActorRequest.newBuilder().setCorrelation(correlation));
            case 28 ->
                    record.setActorJoin(
                            ServiceWireV1.ActorJoin.newBuilder().setCorrelation(correlation));
            default -> throw new AssertionError("unexpected request " + command);
        }
        return ZLinkWireFiles.serviceRecord(record.build().toByteArray());
    }

    private static void assertDecodeDeadline(CompletableFuture<?> response) {
        var failure =
                org.junit.jupiter.api.Assertions.assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> response.get(2, TimeUnit.SECONDS));
        var frameworkFailure =
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        systems.zlink.framework.errors.ZLinkFrameworkException.class,
                        failure.getCause());
        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                frameworkFailure.kind());
        var transportFailure =
                org.junit.jupiter.api.Assertions.assertInstanceOf(
                        systems.zlink.contracts.errors.ZlinkRequestException.class,
                        frameworkFailure.getCause());
        assertEquals(
                systems.zlink.contracts.sockets.RequestResult.TIMED_OUT,
                transportFailure.getResult());
    }

    /** Completes the handshake with a raw peer: its HELLO, then its ADMIT for the node's HELLO. */
    private static void admitPeer(
            ZLinkJavaRawMeshNode node,
            ZLinkJavaRawServicePort port,
            RouterSocket router,
            ZLinkJavaRawServicePort peerPort,
            RouterSocket peer,
            ZLinkServiceNodeDescriptor peerDescriptor)
            throws Exception {
        var wire = new ZLinkServiceM6AWireCodec();
        for (int command :
                new int[] {ServiceRecord.HELLO_FIELD_NUMBER, ServiceRecord.ADMIT_FIELD_NUMBER}) {
            if (command == ServiceRecord.ADMIT_FIELD_NUMBER)
                ZLinkJavaRawMeshNodeTesting.submitHello(node, peerDescriptor.nodeRoutingId());
            peerPort.send(
                            peer,
                            node.localDescriptor.nodeRoutingId(),
                            List.of(wire.encodeAdmission(command, peerDescriptor)))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            node.dispatch(receiveDecodeRecord(port, router));
        }
    }

    private static ZLinkJavaRawServicePort.Inbound receiveDecodeRecord(
            ZLinkJavaRawServicePort port, RouterSocket router) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            if (!port.waitForReadable(router, Duration.ofNanos(deadline - System.nanoTime())))
                continue;
            var received = port.receiveNow(router);
            assertNotNull(received);
            if (!received.frames().isEmpty() && received.frames().getFirst().length != 0)
                return received;
            received.close();
        }
        throw new AssertionError("decode record was not received");
    }

    private static void awaitDecodeCompletion(
            ZLinkJavaRawServicePort port, RouterSocket router, CompletableFuture<?> response) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (!response.isDone() && System.nanoTime() < deadline) {
            port.waitForReady(router, Duration.ZERO);
            try (var received = port.receiveNow(router)) {
                if (received != null
                        && !received.frames().isEmpty()
                        && received.frames().getFirst().length != 0) {
                    assertFalse(
                            ZLinkJavaRawMeshNodeTesting.observedCommand(
                                            received.frames().getFirst())
                                    == ServiceRecord.REPLY_FIELD_NUMBER,
                            "one-way records must not produce ordinary replies");
                }
            }
        }
        assertTrue(response.isDone(), "the existing completion poller must finish the request");
    }

    @Test
    void handshakeAdmissionIsReadyBeforeAnyAck_PerTransportLivenessSection5() throws Exception {
        // 05-transport-liveness.ko.md:228: Ready has no probe-ACK prerequisite.
        RoutingId peerRid = RoutingId.from("handshake-ready-peer");
        RoutingId localRid = RoutingId.from("handshake-ready-local");
        var wire = new ZLinkServiceM6AWireCodec();
        try (var context = Zlink.createContext();
                var peerPort = new ZLinkJavaRawServicePort(context)) {
            var port = new ZLinkJavaRawServicePort(context);
            var router = port.openRouter(localRid, true);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            descriptor(localRid),
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var peer = peerPort.openRouter(peerRid);
                peer.options().probe(true);
                String endpoint = "inproc://handshake-ready-" + java.util.UUID.randomUUID();
                router.bind(endpoint);
                peer.connect(endpoint);
                for (int command :
                        new int[] {
                            ServiceRecord.HELLO_FIELD_NUMBER, ServiceRecord.ADMIT_FIELD_NUMBER
                        }) {
                    if (command == ServiceRecord.ADMIT_FIELD_NUMBER)
                        ZLinkJavaRawMeshNodeTesting.submitHello(node, peerRid);
                    peerPort.send(
                                    peer,
                                    localRid,
                                    List.of(wire.encodeAdmission(command, descriptor(peerRid))))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                    long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
                    while (true) {
                        assertTrue(System.nanoTime() < deadline);
                        assertTrue(
                                port.waitForReadable(
                                        router, Duration.ofNanos(deadline - System.nanoTime())));
                        var inbound = port.receiveNow(router);
                        assertNotNull(inbound);
                        if (inbound.frames().getFirst().length == 0) {
                            inbound.close();
                            continue;
                        }
                        assertEquals(
                                command,
                                ZLinkJavaRawMeshNodeTesting.observedCommand(
                                        inbound.frames().getFirst()));
                        node.dispatch(inbound);
                        break;
                    }
                    assertEquals(
                            command == ServiceRecord.HELLO_FIELD_NUMBER
                                    ? MeshPeerState.CONNECTING
                                    : MeshPeerState.ADMITTED,
                            node.peers().getFirst().state());
                }
                assertEquals(1, node.status().admittedPeerCount());
                assertTrue(node.observePeerRoute(peerRid).ready());
            }
        }
    }

    @Test
    void sourceWideAdmissionReadySelectsOnlyReadyPeers() {
        RoutingId readyRid = RoutingId.from("ready-peer");
        RoutingId pendingRid = RoutingId.from("pending-peer");
        var ready = new ZLinkServiceTopologyRegistry.Peer(descriptor(readyRid), "ready-connection");
        var pending =
                new ZLinkServiceTopologyRegistry.Peer(descriptor(pendingRid), "pending-connection");

        assertEquals(
                List.of(readyRid),
                ZLinkJavaRawMeshNode.readyAdmissionPeerIds(
                        List.of(ready, pending),
                        peer -> peer.connectionId().equals("ready-connection")));
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return new ZLinkServiceNodeDescriptor(
                "mesh",
                rid,
                1,
                1,
                "inproc://" + rid,
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                "test-security",
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }

    @Test
    void ephemeralBindPublishesTheActualListenerEndpoint() {
        try (var context = Zlink.createContext();
                var node = meshNode(context)) {
            node.setRoutingId(RoutingId.from("jvm-ephemeral-endpoint"));
            node.setBind("tcp://127.0.0.1:0");
            node.start();

            String endpoint = node.status().localEndpoint();
            assertTrue(endpoint.startsWith("tcp://127.0.0.1:"));
            assertTrue(!endpoint.endsWith(":0"), endpoint);
        }
    }

    @Test
    void wildcardListenerAdvertisesLoopbackForExpectedRouteAndMessaging() throws Exception {
        RoutingId targetRid = RoutingId.from("jvm-wildcard-target");
        RoutingId sourceRid = RoutingId.from("jvm-wildcard-source");
        try (var context = Zlink.createContext();
                var target = meshNode(context);
                var source = meshNode(context)) {
            target.setRoutingId(targetRid);
            target.setBind("tcp://0.0.0.0:0");
            target.addChannel("game");
            target.setChannelWeight("game", 100);
            source.setRoutingId(sourceRid);
            source.setBind("tcp://127.0.0.1:0");
            target.start();
            source.start();

            String connectEndpoint =
                    ZLinkEndpointNotation.withHost(target.status().localEndpoint(), "127.0.0.1");
            source.connectPeer(connectEndpoint, targetRid);
            awaitState(source, MeshPeerState.ADMITTED);

            var received = new ConcurrentLinkedQueue<ZLinkMeshDispatchRecord>();
            CountDownLatch dispatched = new CountDownLatch(2);
            target.startDispatch(
                    record -> {
                        received.add(record);
                        dispatched.countDown();
                    });
            try (Message packet = Message.from("wildcard.test");
                    Message payload = Message.from(new byte[] {1})) {
                source.spotNode()
                        .sendToNode(targetRid, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            try (Message packet = Message.from("wildcard.channel");
                    Message payload = Message.from(new byte[] {2})) {
                source.spotNode()
                        .sendToChannel("game", List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }

            assertTrue(dispatched.await(2, TimeUnit.SECONDS));
            assertEquals(
                    List.of(RecordKind.NODE_SEND, RecordKind.CHANNEL_SEND),
                    received.stream().map(record -> record.receive().kind()).toList());
            received.forEach(ZLinkMeshDispatchRecord::close);
        }
    }

    @Test
    void wildcardAdvertiseHostFailsListenerStartup() {
        try (var context = Zlink.createContext();
                var node = meshNode(context)) {
            node.setRoutingId(RoutingId.from("jvm-wildcard-advertise"));
            node.setBind("tcp://127.0.0.1:0");
            node.setAdvertiseHost("0.0.0.0");

            assertThrows(ZLinkConfigurationException.class, node::start);
        }
    }

    @Test
    void endpointOnlyAdmittedPeerIsANodeDirectTarget() throws Exception {
        RoutingId targetRid = RoutingId.from("jvm-endpoint-only-target");
        RoutingId sourceRid = RoutingId.from("jvm-endpoint-only-source");
        String targetEndpoint = "inproc://jvm-endpoint-only-target-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var target = meshNode(context);
                var source = meshNode(context)) {
            target.setRoutingId(targetRid);
            target.setBind(targetEndpoint);
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-endpoint-only-source-" + System.nanoTime());
            target.start();
            source.start();

            source.connectPeer(targetEndpoint);
            awaitState(source, MeshPeerState.ADMITTED);
            assertTrue(source.spotNode().classifyNodeSendTarget(targetRid).isEmpty());

            CompletableFuture<ZLinkMeshDispatchRecord> received = new CompletableFuture<>();
            target.startDispatch(received::complete);
            try (Message packet = Message.from("endpoint-only.test");
                    Message payload = Message.from(new byte[] {1})) {
                source.spotNode()
                        .sendToNode(targetRid, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            try (ZLinkMeshDispatchRecord record = received.get(2, TimeUnit.SECONDS)) {
                assertEquals(RecordKind.NODE_SEND, record.receive().kind());
            }
        }
    }

    @Test
    void manualObjectClientPairIsNotRequiredButWeightZeroServerMembershipConnects()
            throws Exception {
        RoutingId leftRid = RoutingId.from("jvm-client-left");
        RoutingId rightRid = RoutingId.from("jvm-client-right");
        String endpoint = "inproc://jvm-client-pair-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var left = meshNode(context);
                var right = meshNode(context)) {
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            left.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-client-right-" + System.nanoTime());
            right.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);

            awaitState(right, MeshPeerState.NOT_REQUIRED);
            assertEquals(
                    ZLinkOneWayCalls.TARGET_NOT_FOUND,
                    right.spotNode().classifyNodeSendTarget(leftRid).orElseThrow());
        }

        String serverEndpoint = "inproc://jvm-client-server-channel-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var left = meshNode(context);
                var right = meshNode(context)) {
            left.setRoutingId(leftRid);
            left.setBind(serverEndpoint);
            left.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            left.addChannel("weight-zero");
            left.setChannelWeight("weight-zero", 0);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-client-caller-" + System.nanoTime());
            right.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            left.start();
            right.start();
            right.connectPeer(serverEndpoint, leftRid);

            awaitState(right, MeshPeerState.ADMITTED);
        }
    }

    @Test
    void securityIdentityMismatchRejectRequiresAdmissionBeforeApplicationRecords()
            throws Exception {
        var targetRid = RoutingId.from("wire-reject-target");
        var peerRid = RoutingId.from("wire-reject-peer");
        var codec = new ZLinkServiceM6AWireCodec();
        var admit =
                List.of(
                        codec.encodeAdmission(
                                ServiceRecord.ADMIT_FIELD_NUMBER, descriptor(peerRid)));
        try (var context = Zlink.createContext();
                var target = meshNode(context);
                var port = new ZLinkJavaRawServicePort(context);
                var peer = port.openRouter(peerRid)) {
            target.setRoutingId(targetRid);
            target.setBind("inproc://wire-reject-" + System.nanoTime());
            target.start();
            peer.connect(target.status().localEndpoint());
            port.send(
                            peer,
                            targetRid,
                            List.of(
                                    codec.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER, descriptor(peerRid))))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            try (var admitted = receiveServiceControl(port, peer, descriptor(peerRid))) {
                assertEquals(
                        ServiceRecord.ADMIT_FIELD_NUMBER,
                        ZLinkJavaRawMeshNodeTesting.observedCommand(admitted.frames().getFirst()));
            }
            port.send(peer, targetRid, admit).toCompletableFuture().get(2, TimeUnit.SECONDS);
            var received = new CompletableFuture<ZLinkMeshDispatchRecord>();
            target.startDispatch(received::complete);
            // The wire reject reason is securityIdentityMismatch.
            port.send(
                            peer,
                            targetRid,
                            List.of(
                                    codec.encodeReject(
                                            ServiceWireV1.RejectReason
                                                    .REJECT_REASON_SECURITY_IDENTITY_MISMATCH)))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            try (var packet = Message.from("wire-reject-marker");
                    var payload = Message.from(new byte[] {1})) {
                port.send(
                                peer,
                                targetRid,
                                ZLinkRouteMeshApplicationWire.bytes(
                                        ZLinkRouteMeshApplicationWire.node(
                                                null, MetadataFrame.getDefaultInstance()),
                                        List.of(packet, payload)))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            // This HELLO is ordered after REJECT and the unadmitted application record.
            // Its ADMIT response proves that both earlier records have been processed.
            port.send(
                            peer,
                            targetRid,
                            List.of(
                                    codec.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER, descriptor(peerRid))))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            while (true) {
                try (var admitted = receiveServiceControl(port, peer, descriptor(peerRid))) {
                    int command =
                            ZLinkJavaRawMeshNodeTesting.observedCommand(
                                    admitted.frames().getFirst());
                    // The prior admission can already have queued descriptor or probe controls.
                    if (command == ServiceRecord.UPDATE_FIELD_NUMBER
                            || command == ServiceRecord.LIVENESS_PROBE_FIELD_NUMBER) continue;
                    assertEquals(ServiceRecord.ADMIT_FIELD_NUMBER, command);
                    break;
                }
            }
            assertFalse(received.isDone(), "REJECT must revoke admission before the next record");
            // The target completes its handshake when it receives the peer's ADMIT.
            port.send(peer, targetRid, admit).toCompletableFuture().get(2, TimeUnit.SECONDS);
            try (var packet = Message.from("wire-readmitted-marker");
                    var payload = Message.from(new byte[] {2})) {
                port.send(
                                peer,
                                targetRid,
                                ZLinkRouteMeshApplicationWire.bytes(
                                        ZLinkRouteMeshApplicationWire.node(
                                                null, MetadataFrame.getDefaultInstance()),
                                        List.of(packet, payload)))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            try (var record = received.get(2, TimeUnit.SECONDS)) {
                assertEquals(RecordKind.NODE_SEND, record.receive().kind());
            }
            assertFalse(
                    target.peers().stream()
                            .anyMatch(row -> row.state() == MeshPeerState.NOT_REQUIRED));
        }
    }

    @Test
    void notRequiredHelloRespondsWithDescriptorAdmission() throws Exception {
        var targetRid = RoutingId.from("wire-reject-client-target");
        var peerRid = RoutingId.from("wire-reject-client-peer");
        var codec = new ZLinkServiceM6AWireCodec();
        var peerDescriptor =
                new ZLinkServiceNodeDescriptor(
                        "mesh",
                        peerRid,
                        1,
                        1,
                        "inproc://wire-reject-client-peer",
                        List.of(),
                        ZLinkServiceNodeDescriptor.State.SERVING,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        1,
                        List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                        ZLinkServiceNodeDescriptor.ObjectRole.CLIENT,
                        1,
                        1,
                        0,
                        0,
                        0);
        try (var context = Zlink.createContext();
                var target = meshNode(context);
                var port = new ZLinkJavaRawServicePort(context);
                var peer = port.openRouter(peerRid)) {
            target.setRoutingId(targetRid);
            target.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            target.setBind("inproc://wire-reject-client-" + System.nanoTime());
            target.start();
            peer.connect(target.status().localEndpoint());
            port.send(
                            peer,
                            targetRid,
                            List.of(
                                    codec.encodeAdmission(
                                            ServiceRecord.HELLO_FIELD_NUMBER, peerDescriptor)))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            try (var response = receiveServiceControl(port, peer, peerDescriptor)) {
                assertEquals(
                        ServiceRecord.ADMIT_FIELD_NUMBER,
                        ZLinkJavaRawMeshNodeTesting.observedCommand(response.frames().getFirst()));
                assertEquals(
                        ZLinkServiceNodeDescriptor.ObjectRole.CLIENT,
                        ZLinkControlWireTestDecoder.decodeAdmission(
                                        codec,
                                        response.frames().getFirst(),
                                        ServiceRecord.ADMIT_FIELD_NUMBER,
                                        targetRid)
                                .objectRole());
            }
        }
    }

    private static ZLinkJavaRawServicePort.Inbound receiveServiceControl(
            ZLinkJavaRawServicePort port,
            RouterSocket router,
            ZLinkServiceNodeDescriptor localDescriptor) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            assertTrue(
                    port.waitForReadable(router, Duration.ofNanos(deadline - System.nanoTime())));
            var received = port.receive(router);
            assertNotNull(received);
            if (received.frames().size() != 1 || received.frames().getFirst().length != 0) {
                var codec = new ZLinkServiceM6AWireCodec();
                if (ZLinkJavaRawMeshNodeTesting.observedCommand(received.frames().getFirst())
                        == ServiceRecord.HELLO_FIELD_NUMBER) {
                    port.send(
                            router,
                            received.source(),
                            List.of(
                                    codec.encodeAdmission(
                                            ServiceRecord.ADMIT_FIELD_NUMBER, localDescriptor)));
                    received.close();
                    continue;
                }
                return received;
            }
            // Core 연결 알림은 빈 frame을 전달하며 runtime도 이 알림을 제외한다.
            received.close();
        }
        throw new AssertionError("service control response was not observed");
    }

    @Test
    void descriptorBackedObjectClientIsNotRequiredAndNodeDirectIsNotFound() {
        RoutingId localRid = RoutingId.from("jvm-auto-client-local");
        RoutingId peerRid = RoutingId.from("jvm-auto-client-peer");
        try (var context = Zlink.createContext();
                var local = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind("inproc://jvm-auto-client-local-" + System.nanoTime());
            local.setObjectRole(ZLinkMeshNodeObjectRole.CLIENT);
            local.start();

            local.markPeerConnectionNotRequired(peerRid, "inproc://jvm-auto-client-peer", 7);

            assertEquals(MeshPeerState.NOT_REQUIRED, local.peers().getFirst().state());
            assertEquals(
                    ZLinkOneWayCalls.TARGET_NOT_FOUND,
                    local.spotNode().classifyNodeSendTarget(peerRid).orElseThrow());
        }
    }

    @Test
    void admittedInboundPeerMarkedNotRequiredIsNotFoundForNodeDirect() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-inbound-not-required-local");
        RoutingId peerRid = RoutingId.from("jvm-inbound-not-required-peer");
        String localEndpoint = "inproc://jvm-inbound-not-required-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-inbound-not-required-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();
            // The peer connects; the local node admits it without an intent of its own.
            peer.connectPeer(localEndpoint, localRid);
            awaitState(peer, MeshPeerState.ADMITTED);
            long deadline = System.nanoTime() + Duration.ofSeconds(5).toNanos();
            while (local.spotNode().classifyNodeSendTarget(peerRid).isPresent()) {
                assertTrue(System.nanoTime() < deadline, "local node did not admit the peer");
                Thread.sleep(5);
            }

            local.markPeerConnectionNotRequired(peerRid, peerEndpoint, 1);

            // Without an intent, a not-required peer is not a node-direct target even while
            // its admission stays in the topology.
            assertEquals(
                    ZLinkOneWayCalls.TARGET_NOT_FOUND,
                    local.spotNode().classifyNodeSendTarget(peerRid).orElseThrow());
        }
    }

    @Test
    void bilateralManualConnectKeepsOneReadyPeer() throws Exception {
        RoutingId lowerRid = RoutingId.from("a");
        RoutingId higherRid = RoutingId.from("z");
        String lowerEndpoint = "inproc://jvm-bilateral-lower-" + System.nanoTime();
        String higherEndpoint = "inproc://jvm-bilateral-higher-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var lower = meshNode(context);
                var higher = meshNode(context)) {
            lower.setRoutingId(lowerRid);
            lower.setBind(lowerEndpoint);
            higher.setRoutingId(higherRid);
            higher.setBind(higherEndpoint);
            lower.start();
            higher.start();

            assertFalse(lower.configuredPeerIds().contains(higherRid));
            assertFalse(lower.isPeerTransportConnected(higherRid));

            lower.connectPeer(higherEndpoint, higherRid);
            higher.connectPeer(lowerEndpoint, lowerRid);

            MeshPeerEntry lowerPeer = awaitAdmitted(lower);
            MeshPeerEntry higherPeer = awaitAdmitted(higher);

            assertEquals(1, lower.peers().size());
            assertEquals(1, higher.peers().size());
            assertEquals(MeshPeerState.ADMITTED, lowerPeer.state());
            assertEquals(MeshPeerState.ADMITTED, higherPeer.state());
            assertTrue(lower.configuredPeerIds().contains(higherRid));
            assertTrue(lower.isPeerTransportConnected(higherRid));
            assertTrue(higher.isPeerTransportConnected(lowerRid));

            CompletableFuture<ZLinkMeshDispatchRecord> received = new CompletableFuture<>();
            higher.startDispatch(received::complete);
            try (Message packet = Message.from("bilateral");
                    Message payload = Message.from(new byte[] {4, 2})) {
                lower.spotNode()
                        .sendToNode(higherRid, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            try (ZLinkMeshDispatchRecord record = received.get(2, TimeUnit.SECONDS)) {
                assertEquals(RecordKind.NODE_SEND, record.receive().kind());
                assertEquals(lowerRid, record.receive().sourceNodeRid());
            }
        }
    }

    @Test
    void lostExpectedPeerRouteReportsTheDirectSendThroughCore() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-closed-local");
        RoutingId peerRid = RoutingId.from("jvm-closed-peer");
        String localEndpoint = "inproc://jvm-closed-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-closed-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "mesh",
                                System::currentTimeMillis,
                                Duration.ofMillis(10),
                                Duration.ofMillis(50));
                var peer =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "mesh",
                                System::currentTimeMillis,
                                Duration.ofMillis(10),
                                Duration.ofMillis(50))) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();
            local.connectPeer(peerEndpoint, peerRid);
            awaitState(local, MeshPeerState.ADMITTED);

            peer.close();
            awaitState(local, MeshPeerState.CONNECTING);
            assertFalse(local.isPeerTransportConnected(peerRid));

            // The intent stays for Core's reconnect (mesh-node §7.1), so the
            // framework does not pre-judge the send; Core's submit result
            // reports that the RID has no route.
            assertTrue(local.spotNode().classifyNodeSendTarget(peerRid).isEmpty());
            try (Message packet = Message.from("lost.packet");
                    Message payload = Message.from("lost")) {
                CompletionStage<Void> submission;
                try {
                    submission = local.spotNode().sendToNode(peerRid, List.of(packet, payload));
                } catch (RuntimeException rejected) {
                    submission = CompletableFuture.failedFuture(rejected);
                }
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                ZLinkOneWayCalls.adaptOneWay(submission).toCompletableFuture()
                                        ::get);
                assertEquals(
                        systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                        ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                        failure.getCause())
                                .kind());
            }
        }
    }

    @Test
    void disconnectedChannelRemainsUnavailableUntilAutoTargetIsRemoved() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-channel-local");
        RoutingId peerRid = RoutingId.from("jvm-channel-peer");
        String localEndpoint = "inproc://jvm-channel-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-channel-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "mesh",
                                System::currentTimeMillis,
                                Duration.ofMillis(10),
                                Duration.ofMillis(50));
                var peer =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "mesh",
                                System::currentTimeMillis,
                                Duration.ofMillis(10),
                                Duration.ofMillis(50))) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            peer.addChannel("game.api");
            peer.setChannelWeight("game.api", 100);
            local.start();
            peer.start();
            local.observePeerAdmissionExpectation(
                            peerRid,
                            peerEndpoint,
                            peer.status().lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .join();
            long intent = local.connectPeer(peerEndpoint, peerRid);
            awaitState(local, MeshPeerState.ADMITTED);
            assertTrue(local.classifyChannelTarget("game.api").isEmpty());

            peer.close();
            awaitState(local, MeshPeerState.CONNECTING);
            assertEquals(
                    ZLinkOneWayCalls.ROUTE_NOT_CONNECTED,
                    local.classifyChannelTarget("game.api").orElseThrow());

            local.forgetPeerAdmissionExpectation(peerRid).toCompletableFuture().join();
            try {
                local.removePeerConnection(intent);
            } catch (RuntimeException alreadyDisconnected) {
                // The remote inproc endpoint has already closed. The intent
                // cleanup still removes its last-admitted channel knowledge.
            }
            assertEquals(
                    ZLinkOneWayCalls.TARGET_NOT_FOUND,
                    local.classifyChannelTarget("game.api").orElseThrow());
        }
    }

    @Test
    void descriptorBackedPeerIntentRequiresLifecycleAndSecurityFence() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-descriptor-fence-local");
        RoutingId peerRid = RoutingId.from("jvm-descriptor-fence-peer");
        String localEndpoint = "inproc://jvm-descriptor-fence-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-descriptor-fence-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();

            long intent =
                    local.connectPeer(
                            peerEndpoint,
                            peerRid,
                            peer.status().lifecycleGeneration() + 1,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            awaitState(local, MeshPeerState.ERROR);
            assertFalse(
                    local.peers().stream()
                            .anyMatch(peerEntry -> peerEntry.state() == MeshPeerState.ADMITTED));

            assertThrows(
                    IllegalStateException.class,
                    () ->
                            local.replacePeerConnection(
                                    peerEndpoint,
                                    peerRid,
                                    peer.status().lifecycleGeneration(),
                                    "wrong-security-identity"));
            awaitIntentClosed(local, intent);
            intent =
                    local.replacePeerConnection(
                            peerEndpoint,
                            peerRid,
                            peer.status().lifecycleGeneration(),
                            "wrong-security-identity");
            awaitState(local, MeshPeerState.ERROR);
            assertFalse(
                    local.peers().stream()
                            .anyMatch(peerEntry -> peerEntry.state() == MeshPeerState.ADMITTED));

            assertThrows(
                    IllegalStateException.class,
                    () ->
                            local.replacePeerConnection(
                                    peerEndpoint,
                                    peerRid,
                                    peer.status().lifecycleGeneration(),
                                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY));
            awaitIntentClosed(local, intent);
            intent =
                    local.replacePeerConnection(
                            peerEndpoint,
                            peerRid,
                            peer.status().lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            awaitState(local, MeshPeerState.ADMITTED);
        }
    }

    @Test
    void inboundHelloFromStoreExpectedPeerIsAdmittedWithoutLocalDial() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-store-expected-local");
        RoutingId peerRid = RoutingId.from("jvm-store-expected-peer");
        String localEndpoint = "inproc://jvm-store-expected-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-store-expected-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();

            // Location-store reconciliation has observed the peer, but this
            // node is not the deterministic auto-connect initiator. The
            // remote peer therefore dials us and its HELLO must still pass
            // the descriptor fence and receive ADMIT.
            local.observePeerAdmissionExpectation(
                            peerRid,
                            peerEndpoint,
                            peer.status().lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .join();
            peer.connectPeer(localEndpoint, localRid);

            awaitState(local, MeshPeerState.ADMITTED);
            awaitState(peer, MeshPeerState.ADMITTED);
        }
    }

    @Test
    void expectedRouteMismatchDiagnosticNamesEveryDifferentField() {
        ZLinkServiceNodeDescriptor incoming = descriptor(RoutingId.from("jvm-mismatch-peer"));

        assertEquals(
                "endpoint,security-identity,lifecycle-generation",
                ZLinkJavaRawMeshNode.expectedRouteMismatchFields(
                        "inproc://jvm-other-peer", "unexpected-identity", 2, incoming));
    }

    @Test
    void expectedRouteMismatchLogsReasonAndBothEndpoints() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-log-mismatch-local");
        RoutingId peerRid = RoutingId.from("jvm-log-mismatch-peer");
        String localEndpoint = "inproc://jvm-log-mismatch-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-log-mismatch-peer-" + System.nanoTime();
        String expectedEndpoint = "inproc://jvm-log-mismatch-expected-" + System.nanoTime();
        ConcurrentLinkedQueue<String> warnings = new ConcurrentLinkedQueue<>();
        Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        warnings.add(record.getMessage());
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        Logger logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        logger.addHandler(handler);
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();
            local.observePeerAdmissionExpectation(
                            peerRid,
                            expectedEndpoint,
                            peer.status().lifecycleGeneration(),
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            ZLinkMeshNodeObjectRole.NONE)
                    .toCompletableFuture()
                    .join();

            peer.connectPeer(localEndpoint, localRid);
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            boolean observed = false;
            while (!observed && System.nanoTime() < deadline) {
                observed =
                        warnings.stream()
                                .anyMatch(
                                        message ->
                                                message.contains("reason=expected-route-mismatch")
                                                        && message.contains(
                                                                "intentEndpoint="
                                                                        + expectedEndpoint)
                                                        && message.contains(
                                                                "advertisedEndpoint="
                                                                        + peerEndpoint));
                if (!observed) {
                    Thread.sleep(1);
                }
            }
            assertTrue(observed);
        } finally {
            logger.removeHandler(handler);
        }
    }

    @Test
    void descriptorFenceReplacesEndpointOnlyIntent() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-descriptor-replace-local");
        RoutingId peerRid = RoutingId.from("jvm-descriptor-replace-peer");
        String localEndpoint = "inproc://jvm-descriptor-replace-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-descriptor-replace-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();

            long intent = local.connectPeer(peerEndpoint);
            awaitTransport(local, peerEndpoint);
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            local.replacePeerConnection(
                                    peerEndpoint,
                                    peerRid,
                                    peer.status().lifecycleGeneration(),
                                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY));

            peer.close();
            try (var replacementPeer = new ZLinkJavaRawMeshNode(context, "mesh")) {
                replacementPeer.setRoutingId(peerRid);
                replacementPeer.setBind(peerEndpoint);
                replacementPeer.start();
                awaitIntentClosed(local, intent);
                long fencedIntent =
                        local.replacePeerConnection(
                                peerEndpoint,
                                peerRid,
                                replacementPeer.status().lifecycleGeneration(),
                                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);

                MeshPeerEntry admitted = awaitState(local, MeshPeerState.ADMITTED);
                assertEquals(fencedIntent, admitted.connectionIntentId());
                assertEquals(
                        replacementPeer.status().lifecycleGeneration(),
                        admitted.lifecycleGeneration());
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                local.replacePeerConnection(
                                        peerEndpoint,
                                        peerRid,
                                        replacementPeer.status().lifecycleGeneration() + 1,
                                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY));
            }
        }
    }

    @Test
    void observedInprocCloseDoesNotFenceDescriptorReplacement() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-observed-close-local");
        RoutingId peerRid = RoutingId.from("jvm-observed-close-peer");
        String localEndpoint = "inproc://jvm-observed-close-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-observed-close-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();

            long originalIntent = local.connectPeer(peerEndpoint, peerRid);
            awaitState(local, MeshPeerState.ADMITTED);
            peer.close();
            awaitState(local, MeshPeerState.CONNECTING);
            awaitTransportClosed(local, peerEndpoint);

            try (var replacementPeer = new ZLinkJavaRawMeshNode(context, "mesh")) {
                replacementPeer.setRoutingId(peerRid);
                replacementPeer.setBind(peerEndpoint);
                replacementPeer.start();
                // The first call requests closure of the old intent.
                assertThrows(
                        IllegalStateException.class,
                        () ->
                                local.replacePeerConnection(
                                        peerEndpoint,
                                        peerRid,
                                        replacementPeer.status().lifecycleGeneration(),
                                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY));
                awaitPeerIntentClose(local, originalIntent);
                long replacementIntent =
                        local.replacePeerConnection(
                                peerEndpoint,
                                peerRid,
                                replacementPeer.status().lifecycleGeneration(),
                                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);

                MeshPeerEntry admitted = awaitState(local, MeshPeerState.ADMITTED);
                assertEquals(replacementIntent, admitted.connectionIntentId());
            }
        }
    }

    @Test
    void repeatedDescriptorReplacementKeepsThePendingIntent() throws Exception {
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            RoutingId peerRid = RoutingId.from("jvm-same-descriptor-peer");
            local.setRoutingId(RoutingId.from("jvm-same-descriptor-local"));
            local.setBind("inproc://jvm-same-descriptor-local-" + System.nanoTime());
            peer.setRoutingId(peerRid);
            String endpoint = "inproc://jvm-same-descriptor-peer-" + System.nanoTime();
            peer.setBind(endpoint);
            local.start();
            peer.start();
            long generation = peer.status().lifecycleGeneration();
            String identity = ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY;
            long intent = local.connectPeer(endpoint, peerRid, generation, identity);

            assertEquals(
                    intent, local.replacePeerConnection(endpoint, peerRid, generation, identity));
            assertEquals(List.of(intent), local.connectionIntentIds());
            assertFalse(local.isPeerConnectionClosing(intent));
        }
    }

    @Test
    void replacementDoesNotSkipAConnectionBeforeItsReadyEvent() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-pre-ready-replace-local");
        RoutingId peerRid = RoutingId.from("jvm-pre-ready-replace-peer");
        String localEndpoint = "inproc://jvm-pre-ready-replace-local-" + System.nanoTime();
        String peerEndpoint = "inproc://jvm-pre-ready-replace-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind(localEndpoint);
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();
            peer.start();

            long intent = local.connectPeer(peerEndpoint);
            assertThrows(
                    IllegalStateException.class,
                    () ->
                            local.replacePeerConnection(
                                    peerEndpoint,
                                    peerRid,
                                    peer.status().lifecycleGeneration(),
                                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY));

            peer.close();
            try (var replacementPeer = new ZLinkJavaRawMeshNode(context, "mesh")) {
                replacementPeer.setRoutingId(peerRid);
                replacementPeer.setBind(peerEndpoint);
                replacementPeer.start();
                awaitIntentClosed(local, intent);
                long replacementIntent =
                        local.replacePeerConnection(
                                peerEndpoint,
                                peerRid,
                                replacementPeer.status().lifecycleGeneration(),
                                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);

                MeshPeerEntry admitted = awaitState(local, MeshPeerState.ADMITTED);
                assertEquals(replacementIntent, admitted.connectionIntentId());
            }
        }
    }

    @Test
    void replacementClosesIntentThatNeverConnected() throws Exception {
        RoutingId localRid = RoutingId.from("jvm-never-connected-replace-local");
        RoutingId peerRid = RoutingId.from("jvm-never-connected-replace-peer");
        String peerEndpoint = "inproc://jvm-never-connected-replace-peer-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var local = meshNode(context);
                var peer = meshNode(context)) {
            local.setRoutingId(localRid);
            local.setBind("inproc://jvm-never-connected-replace-local-" + System.nanoTime());
            peer.setRoutingId(peerRid);
            peer.setBind(peerEndpoint);
            local.start();

            long originalIntent = local.connectPeer(peerEndpoint);
            try {
                local.replacePeerConnection(
                        peerEndpoint,
                        peerRid,
                        1,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
            } catch (IllegalStateException closing) {
                // The host observes the same close and retries on its next directory read.
            }
            local.drainPeerCloseRequests();
            // Keep the listener absent until Core has retired the original intent.
            awaitIntentClosed(local, originalIntent);
            peer.start();
            long replacementIntent = 0;
            long deadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            while (System.nanoTime() < deadline) {
                try {
                    replacementIntent =
                            local.replacePeerConnection(
                                    peerEndpoint,
                                    peerRid,
                                    peer.status().lifecycleGeneration(),
                                    ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY);
                    break;
                } catch (IllegalStateException closing) {
                    Thread.sleep(10);
                }
            }
            assertTrue(replacementIntent != 0, "replacement remained blocked after disconnect");
            assertTrue(replacementIntent != originalIntent);
            assertEquals(
                    replacementIntent,
                    awaitState(local, MeshPeerState.ADMITTED).connectionIntentId());
            long readyDeadline = System.nanoTime() + Duration.ofSeconds(3).toNanos();
            while (local.readyPeerCount() == 0 && System.nanoTime() < readyDeadline) {
                Thread.sleep(10);
            }
            assertEquals(1, local.readyPeerCount());
        }
    }

    @Test
    void command42ReceivesCommand43ThroughInfrastructureDispatcher() throws Exception {
        String endpoint = "inproc://jvm-m6c-session-seal-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-m6c-seal-source");
        RoutingId sessionOwnerRid = RoutingId.from("jvm-m6c-seal-owner");
        RoutingId sessionRid = RoutingId.from("jvm-m6c-seal-session");
        var codec = new ZLinkServiceM6BWireCodec();
        var seal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                "coordinator", 3, sourceRid, 4, "store-v5"),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new systems.zlink.framework.runtime.internal.backend
                                        .ZLinkBackendActorRef(sourceRid, "actor", 6),
                                4,
                                10,
                                11),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                sessionOwnerRid, 7, "session-owner", 8, sessionRid, 9),
                        RoutingId.from("relocation-target"),
                        7);
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var sessionOwner = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-m6c-seal-source-" + System.nanoTime());
            sessionOwner.setRoutingId(sessionOwnerRid);
            sessionOwner.setBind(endpoint);
            AtomicInteger applicationDispatches = new AtomicInteger();
            sessionOwner.startDispatch(
                    record -> {
                        applicationDispatches.incrementAndGet();
                        record.close();
                    });
            sessionOwner.setSessionRelocationSealHandler(
                    (receivingNode, actualSource, encoded) -> {
                        assertEquals(sessionOwnerRid, receivingNode);
                        assertEquals(sourceRid, actualSource);
                        assertEquals(seal, encoded);
                        return CompletableFuture.completedFuture(
                                new ZLinkServiceM6BWireCodec.SessionRelocationSealed(
                                        seal.relocation(),
                                        seal.coordinator(),
                                        seal.actor(),
                                        seal.session(),
                                        ServiceWireV1.SessionSealResult
                                                .SESSION_SEAL_RESULT_SEALED));
                    });
            source.start();
            sessionOwner.start();
            source.connectPeer(endpoint, sessionOwnerRid);
            awaitAdmitted(source);

            var sealed =
                    source.sealSessionRelocation(sessionOwnerRid, seal, Duration.ofSeconds(2))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);

            assertEquals(seal.relocation(), sealed.relocation());
            assertEquals(seal.session(), sealed.session());
            assertEquals(0, applicationDispatches.get());
        }
    }

    @Test
    void blockedBoundSessionSendDoesNotBlockAnotherBindingSeal() throws Exception {
        String endpoint = "inproc://jvm-blocked-bound-send-" + System.nanoTime();
        RoutingId ownerRid = RoutingId.from("jvm-blocked-bound-owner");
        RoutingId sourceRid = RoutingId.from("jvm-blocked-bound-source");
        var seal =
                new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(21, 22),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                "source", 2, sourceRid, 1, "store-v5"),
                        ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                        new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                new ZLinkBackendActorRef(sourceRid, "seal-actor", 1), 1, 2, 3),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                ownerRid, 1, "session-owner", 1, RoutingId.from("seal-session"), 9),
                        RoutingId.from("relocation-target"),
                        7);
        var sendEntered = new CompletableFuture<Void>();
        var blockedSend = new CompletableFuture<Boolean>();
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var peerPort = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(ownerRid, true);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(ownerRid), port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            descriptor(ownerRid),
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var peer = peerPort.openRouter(sourceRid);
                peerPort.ensureReceivePollerRegistered(peer);
                peer.options().probe(true);
                router.bind(endpoint);
                peer.connect(endpoint);
                admitPeer(node, port, router, peerPort, peer, descriptor(sourceRid));
                node.setBoundSessionSendHandler(
                        (sender, generation, command, payload, remote) -> {
                            sendEntered.complete(null);
                            return blockedSend;
                        });
                node.setSessionRelocationSealHandler(
                        (receiver, sender, command) ->
                                CompletableFuture.completedFuture(
                                        ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                                                command,
                                                ServiceWireV1.SessionSealResult
                                                        .SESSION_SEAL_RESULT_SEALED)));

                try {
                    var push =
                            ZLinkRouteMeshApplicationWire.boundSession(
                                    new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                            new ZLinkBackendActorRef(sourceRid, "blocked-actor", 1),
                                            1,
                                            2,
                                            3),
                                    5,
                                    -1);
                    try (var frame =
                            Message.from(
                                    ZLinkStreamFrameCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "blocked",
                                                    java.util.Map.of(),
                                                    java.util.Optional.empty()),
                                            new byte[] {1}))) {
                        peerPort.send(
                                        peer,
                                        ownerRid,
                                        ZLinkRouteMeshApplicationWire.bytes(push, List.of(frame)))
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS);
                    }
                    node.dispatch(
                            receiveCommand(
                                    port, router, ServiceRecord.BOUND_SESSION_SEND_FIELD_NUMBER));
                    sendEntered.get(2, TimeUnit.SECONDS);
                    peerPort.send(
                                    peer,
                                    ownerRid,
                                    List.of(
                                            new ZLinkServiceM6BWireCodec()
                                                    .encodeSessionRelocationSeal(seal)))
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                    node.dispatch(
                            receiveCommand(
                                    port,
                                    router,
                                    ServiceRecord.SESSION_RELOCATION_SEAL_FIELD_NUMBER));
                    try (var inbound =
                            receiveCommand(
                                    peerPort,
                                    peer,
                                    ServiceRecord.SESSION_RELOCATION_SEALED_FIELD_NUMBER)) {
                        var sealed =
                                new ZLinkServiceM6BWireCodec()
                                        .projectSessionRelocationSealed(
                                                ZLinkJavaRawMeshNodeTesting.record(
                                                                inbound.frames().getFirst())
                                                        .getSessionRelocationSealed());
                        assertTrue(sealed.echoes(seal));
                    }
                    assertFalse(blockedSend.isDone());
                } finally {
                    blockedSend.complete(true);
                }
            }
        }
    }

    @Test
    void generatedOneWaySessionSealPairsWithFirstSealedResult() throws Exception {
        String fixture = "session-relocation-barrier-v2.json";
        byte[] seal = canonicalCommand(fixture, ServiceRecord.SESSION_RELOCATION_SEAL_FIELD_NUMBER);
        byte[] sealed =
                canonicalCommand(fixture, ServiceRecord.SESSION_RELOCATION_SEALED_FIELD_NUMBER);
        var codec = new ZLinkServiceM6BWireCodec();
        var sessionOwner =
                ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(codec, seal)
                        .session()
                        .nodeRid();
        RoutingId localRid = RoutingId.from("seal-requester");
        String endpoint = "inproc://golden-session-seal-" + System.nanoTime();
        try (var context = Zlink.createContext();
                var peerPort = new ZLinkJavaRawServicePort(context)) {
            var port = new ZLinkJavaRawServicePort(context);
            var router = port.openRouter(localRid, true);
            var topology = new ZLinkServiceTopologyRegistry(descriptor(localRid), port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            descriptor(localRid),
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var peer = peerPort.openRouter(sessionOwner);
                peerPort.ensureReceivePollerRegistered(peer);
                peer.options().probe(true);
                router.bind(endpoint);
                peer.connect(endpoint);
                admitPeer(node, port, router, peerPort, peer, descriptor(sessionOwner));
                assertEquals(1, node.status().admittedPeerCount());

                var completion =
                        node.sealSessionRelocation(
                                        sessionOwner,
                                        ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(
                                                codec, seal),
                                        Duration.ofSeconds(2))
                                .toCompletableFuture();
                AtomicInteger completions = new AtomicInteger();
                var observed =
                        completion.whenComplete((result, failure) -> completions.incrementAndGet());
                try (var outgoing =
                        receiveCommand(
                                peerPort,
                                peer,
                                ServiceRecord.SESSION_RELOCATION_SEAL_FIELD_NUMBER)) {
                    assertArrayEquals(seal, outgoing.frames().getFirst());
                    assertEquals(1, node.operationRegistry().pendingCount());
                    var invalidFence =
                            ServiceWireV1.ServiceRecord.parseFrom(
                                    systems.zlink.framework.runtime.internal.service
                                            .ZLinkRecordCodec.decode(ByteBuffer.wrap(sealed))
                                            .head())
                                    .toBuilder();
                    invalidFence.getSessionRelocationSealedBuilder().setBindingGeneration(7);
                    sendOneWaySealResult(
                            peerPort,
                            peer,
                            localRid,
                            node,
                            port,
                            router,
                            ZLinkWireFiles.serviceRecord(invalidFence.build().toByteArray()));
                    assertEquals(
                            1,
                            node.operationRegistry().pendingCount(),
                            "a changed binding fence cannot claim the participant");
                    assertFalse(completion.isDone());

                    sendOneWaySealResult(peerPort, peer, localRid, node, port, router, sealed);
                    assertEquals(0, node.operationRegistry().pendingCount());
                    sendOneWaySealResult(peerPort, peer, localRid, node, port, router, sealed);
                    var changedResult =
                            ServiceWireV1.ServiceRecord.parseFrom(
                                    systems.zlink.framework.runtime.internal.service
                                            .ZLinkRecordCodec.decode(ByteBuffer.wrap(sealed))
                                            .head())
                                    .toBuilder();
                    changedResult
                            .getSessionRelocationSealedBuilder()
                            .setSealResult(
                                    ServiceWireV1.SessionSealResult
                                            .SESSION_SEAL_RESULT_BINDING_ABSENT);
                    sendOneWaySealResult(
                            peerPort,
                            peer,
                            localRid,
                            node,
                            port,
                            router,
                            ZLinkWireFiles.serviceRecord(changedResult.build().toByteArray()));

                    assertArrayEquals(
                            sealed,
                            codec.encodeSessionRelocationSealed(observed.get(2, TimeUnit.SECONDS)));
                    assertEquals(1, completions.get());
                    assertEquals(0, node.operationRegistry().pendingCount());
                    var command =
                            ZLinkControlWireTestDecoder.decodeSessionRelocationSeal(codec, seal);
                    var session = command.session();
                    var blocker =
                            node.reserveSessionReply(
                                    sessionOwner,
                                    session.sessionRid(),
                                    session.bindingGeneration());
                    var second =
                            node.sealSessionRelocation(sessionOwner, command, Duration.ofSeconds(2))
                                    .toCompletableFuture();
                    sendOneWaySealResult(peerPort, peer, localRid, node, port, router, sealed);
                    assertFalse(second.isDone());
                    blocker.discard();
                    try (var barrier =
                            receiveCommand(
                                    peerPort,
                                    peer,
                                    ServiceRecord.SESSION_RELOCATION_SEAL_FIELD_NUMBER)) {
                        assertArrayEquals(seal, barrier.frames().getFirst());
                        assertFalse(second.isDone());
                        sendOneWaySealResult(
                                peerPort,
                                peer,
                                localRid,
                                node,
                                port,
                                router,
                                ZLinkWireFiles.serviceRecord(changedResult.build().toByteArray()));
                        assertEquals(
                                ServiceWireV1.SessionSealResult.SESSION_SEAL_RESULT_BINDING_ABSENT,
                                second.get(2, TimeUnit.SECONDS).result());
                    }
                    assertNull(outgoing.requestSequence());
                }
            }
        }
    }

    @ParameterizedTest
    @ValueSource(strings = {"receipt", "disconnect", "deadline"})
    void boundRequestSurvivesSourceExitOnlyAfterCoreReceipt(String outcome) throws Exception {
        boolean receipt = outcome.equals("receipt");
        boolean expired = outcome.equals("deadline");
        var owner = RoutingId.from("session-owner");
        var source = RoutingId.from("source-actor");
        var local = descriptor(owner);
        var target = RoutingId.from("target-actor");
        var actor = new ZLinkBackendActorRef(source, "transferred", 1);
        var timeout = expired ? Duration.ofMillis(500) : Duration.ofSeconds(2);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var targetPort = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(owner, true);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var node =
                            ZLinkJavaRawMeshNodeTesting.create(
                                    "mesh",
                                    port,
                                    router,
                                    local,
                                    topology,
                                    java.util.Map.of(),
                                    Runnable::run);
                    var header =
                            Message.from(
                                    ZLinkStreamHeaderCodec.encode(
                                            new ZLinkStreamHeader(
                                                    "request",
                                                    java.util.Map.of(),
                                                    java.util.Optional.of(42L))));
                    var payload = Message.from("payload")) {
                node.setRoutingId(owner);
                var client = new java.util.concurrent.CopyOnWriteArrayList<String>();
                CompletableFuture<Void> terminal;
                ZLinkServiceRelocationWireCodec.Operation id;
                String endpoint = "inproc://receipt-" + System.nanoTime();
                router.bind(endpoint);
                try (var sourcePort = new ZLinkJavaRawServicePort(context)) {
                    var peer = sourcePort.openRouter(source);
                    sourcePort.ensureReceivePollerRegistered(peer);
                    peer.options().probe(true);
                    peer.connect(endpoint);
                    admitPeer(node, port, router, sourcePort, peer, descriptor(source));
                    node.spotNode().rememberActorAuthority(actor, 1, 1, 1);
                    var request =
                            node.requestBoundActorAsync(
                                            actor,
                                            RoutingId.from("stream"),
                                            5,
                                            3,
                                            42,
                                            List.of(header, payload),
                                            timeout)
                                    .toCompletableFuture();
                    terminal =
                            request.handle(
                                    (parts, failure) -> {
                                        if (failure != null) {
                                            assertBoundRequestFailure(failure, expired);
                                            client.add(outcome);
                                        } else {
                                            try {
                                                client.add(parts.getFirst().toUtf8String());
                                            } finally {
                                                parts.forEach(Message::close);
                                            }
                                        }
                                        return (Void) null;
                                    });
                    try (var inbound =
                            receiveCommand(
                                    sourcePort, peer, ServiceRecord.ACTOR_REQUEST_FIELD_NUMBER)) {
                        var body =
                                ZLinkJavaRawMeshNodeTesting.record(inbound.frames().getFirst())
                                        .getActorRequest();
                        id =
                                new ZLinkServiceRelocationWireCodec.Operation(
                                        body.getOperation().getHigh(),
                                        body.getOperation().getLow());
                        if (receipt) {
                            try (var reply =
                                    Message.from(
                                            ZLinkServiceM6AWireCodec.encodeBoundSessionReplied(
                                                    body.getCorrelation()))) {
                                sourcePort.replyMessages(
                                        peer, owner, inbound.requestSequence(), List.of(reply));
                            }
                            // The following record forces the owner to consume the preceding Core
                            // reply.
                            sourcePort
                                    .send(
                                            peer,
                                            owner,
                                            List.of(
                                                    new ZLinkServiceM6AWireCodec()
                                                            .encodeAdmission(
                                                                    ServiceRecord
                                                                            .HELLO_FIELD_NUMBER,
                                                                    descriptor(source))))
                                    .toCompletableFuture()
                                    .get(2, TimeUnit.SECONDS);
                            try (var marker = receiveDecodeRecord(port, router)) {
                                assertEquals(
                                        ServiceRecord.HELLO_FIELD_NUMBER,
                                        ZLinkJavaRawMeshNodeTesting.observedCommand(
                                                marker.frames().getFirst()));
                            }
                            assertFalse(request.isDone());
                        }
                    }
                    // Let the deadline win while the source route is still connected.
                    if (expired) awaitDecodeCompletion(port, router, terminal);
                }
                if (!receipt) {
                    if (!expired) awaitDecodeCompletion(port, router, terminal);
                    terminal.get(2, TimeUnit.SECONDS);
                    assertEquals(List.of(outcome), client);
                }
                var destination = targetPort.openRouter(target);
                targetPort.ensureReceivePollerRegistered(destination);
                destination.options().probe(true);
                destination.connect(endpoint);
                admitPeer(node, port, router, targetPort, destination, descriptor(target));
                node.confirmLocalOwnerFence(
                        new ZLinkInternalMeshNode.PeerAuthorityFence(owner, 1, "session", 1));
                node.observePeerAdmissionExpectation(
                                target,
                                descriptor(target).advertisedEndpoint(),
                                1,
                                "test-security",
                                ZLinkMeshNodeObjectRole.NONE)
                        .toCompletableFuture()
                        .join();
                var row =
                        new ZLinkAutoConnectPeer(
                                ZLinkAutoConnectType.ROUTE_MESH,
                                "mesh",
                                target,
                                ZLinkLocationRole.ROUTER,
                                descriptor(target).advertisedEndpoint(),
                                1,
                                ZLinkFrameworkRuntimeState.SERVING,
                                1,
                                java.util.Map.of(),
                                List.of(),
                                "target",
                                2,
                                java.time.Instant.EPOCH);
                node.refreshSessionFences(List.of(row), null).toCompletableFuture().join();
                node.setBoundSessionSendHandler(
                        (sender, generation, command, data, remote) -> {
                            var parts = ZLinkServiceM6AWireCodec.decodeFrameworkMultipart(data);
                            try {
                                client.add(
                                        new String(
                                                ZLinkStreamFrameCodec.tryDecode(
                                                                parts.getFirst().toByteArray())
                                                        .orElseThrow()
                                                        .body(),
                                                java.nio.charset.StandardCharsets.UTF_8));
                            } finally {
                                parts.forEach(Message::close);
                            }
                            return CompletableFuture.completedFuture(true);
                        });
                var seal =
                        new ZLinkServiceM6BWireCodec.SessionRelocationSeal(
                                new ZLinkServiceM6BWireCodec.RelocationIdentity(11, 12),
                                new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                        "target", 2, target, 1, "v7"),
                                ZLinkServiceM6BWireCodec.RelocationRole.SOURCE,
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(actor, 1, 2, 2),
                                new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                        owner, 1, "session", 1, RoutingId.from("stream"), 5),
                                target,
                                2);
                node.setSessionRelocationSealHandler(
                        (receiver, sender, command) -> {
                            assertEquals(target, sender);
                            assertEquals(seal, command);
                            assertEquals(List.of(receipt ? "target result" : outcome), client);
                            return CompletableFuture.completedFuture(
                                    ZLinkServiceM6BWireCodec.SessionRelocationSealed.replyTo(
                                            command,
                                            ServiceWireV1.SessionSealResult
                                                    .SESSION_SEAL_RESULT_SEALED));
                        });
                var relay =
                        new ZLinkServiceRelocationWireCodec.ReplyRelay(
                                id,
                                42,
                                new ZLinkServiceRelocationWireCodec.RelocationId(11, 12),
                                13,
                                new ZLinkServiceRelocationWireCodec.CoordinatorFence(
                                        "target", 2, target, 1, "v7"),
                                1,
                                2,
                                RequestResult.OK.value(),
                                0);
                var wire = new ZLinkServiceRelocationWireCodec();
                ZLinkServiceRelocationWireCodec.StoredReply result;
                try (var part = Message.from("target result")) {
                    var multipart =
                            ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(part));
                    result =
                            new ZLinkServiceRelocationWireCodec.StoredReply(
                                    relay, multipart.descriptor(), multipart.payload());
                }
                var frames = wire.encodeReplyRelayFrames(result);
                var push =
                        ZLinkRouteMeshApplicationWire.boundSession(
                                new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                        new ZLinkBackendActorRef(target, actor.actorId(), 1),
                                        1,
                                        2,
                                        2),
                                5,
                                -1);
                try (var frame =
                        Message.from(
                                ZLinkStreamFrameCodec.encode(
                                        new ZLinkStreamHeader(
                                                "push",
                                                java.util.Map.of(),
                                                java.util.Optional.empty()),
                                        "push"
                                                .getBytes(
                                                        java.nio.charset.StandardCharsets
                                                                .UTF_8)))) {
                    targetPort.send(destination, owner, frames).toCompletableFuture().join();
                    targetPort
                            .send(
                                    destination,
                                    owner,
                                    List.of(
                                            new ZLinkServiceM6BWireCodec()
                                                    .encodeSessionRelocationSeal(seal)))
                            .toCompletableFuture()
                            .join();
                    targetPort
                            .send(
                                    destination,
                                    owner,
                                    ZLinkRouteMeshApplicationWire.bytes(push, List.of(frame)))
                            .toCompletableFuture()
                            .join();
                    targetPort.send(destination, owner, frames).toCompletableFuture().join();
                }
                for (int command :
                        new int[] {
                            ServiceRecord.REPLY_RELAY_FIELD_NUMBER,
                            ServiceRecord.SESSION_RELOCATION_SEAL_FIELD_NUMBER,
                            ServiceRecord.BOUND_SESSION_SEND_FIELD_NUMBER,
                            ServiceRecord.REPLY_RELAY_FIELD_NUMBER
                        }) {
                    node.dispatch(receiveCommand(port, router, command));
                }
                var relayStatuses = new ArrayList<Integer>();
                var sealAckReceived = false;
                while (relayStatuses.size() < 2 || !sealAckReceived) {
                    try (var inbound = receiveDecodeRecord(targetPort, destination)) {
                        int command =
                                ZLinkJavaRawMeshNodeTesting.observedCommand(
                                        inbound.frames().getFirst());
                        // The peer also receives admission and liveness records.
                        if (command != ServiceRecord.SESSION_RELOCATION_SEALED_FIELD_NUMBER
                                && command != ServiceRecord.REPLY_RELAY_ACK_FIELD_NUMBER) continue;
                        if (command == ServiceRecord.SESSION_RELOCATION_SEALED_FIELD_NUMBER) {
                            var sealed =
                                    new ZLinkServiceM6BWireCodec()
                                            .projectSessionRelocationSealed(
                                                    ZLinkJavaRawMeshNodeTesting.record(
                                                                    inbound.frames().getFirst())
                                                            .getSessionRelocationSealed());
                            assertTrue(sealed.echoes(seal));
                            sealAckReceived = true;
                            continue;
                        }
                        int index = relayStatuses.size();
                        var ack =
                                wire.projectReplyRelayAck(
                                        ZLinkJavaRawMeshNodeTesting.record(
                                                        inbound.frames().getFirst())
                                                .getReplyRelayAck());
                        assertEquals(
                                receipt && index == 0
                                        ? ZLinkServiceRelocationWireCodec.ReplyRelayAck
                                                .TERMINAL_RECEIVED
                                        : ZLinkServiceRelocationWireCodec.ReplyRelayAck
                                                .ALREADY_TERMINAL,
                                ack.status());
                        relayStatuses.add(ack.status());
                    }
                }
                terminal.get(2, TimeUnit.SECONDS);
                assertEquals(List.of(receipt ? "target result" : outcome, "push"), client);
                assertEquals(0, node.operationRegistry().pendingCount());
            }
        }
    }

    private static void assertBoundRequestFailure(Throwable failure, boolean expired) {
        var cause = ZLinkJavaRawMeshNode.unwrap(failure);
        var error = assertInstanceOf(ZLinkFrameworkException.class, cause);
        assertEquals(
                expired
                        ? ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED
                        : ZLinkFrameworkErrorKind.UNAVAILABLE,
                error.kind());
        assertEquals(
                expired ? RequestResult.TIMED_OUT : RequestResult.NOT_CONNECTED,
                ZLinkJavaRawMeshNode.requestResult(error.getCause()));
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void boundSessionCloseReplyCompletesAccordingToPayloadPresence(boolean withPayload)
            throws Exception {
        var localRid = RoutingId.from("close-reply-requester");
        var ownerRid = RoutingId.from("close-reply-owner");
        var local = descriptor(localRid);
        var owner = descriptor(ownerRid);
        var timeout = Duration.ofSeconds(2);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var peerPort = new ZLinkJavaRawServicePort(context)) {
            var router = port.openRouter(localRid, true);
            var topology = new ZLinkServiceTopologyRegistry(local, port.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            port,
                            router,
                            local,
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                var peer = peerPort.openRouter(ownerRid);
                peerPort.ensureReceivePollerRegistered(peer);
                peer.options().probe(true);
                String endpoint = "inproc://bound-session-close-reply-" + System.nanoTime();
                router.bind(endpoint);
                peer.connect(endpoint);
                admitPeer(node, port, router, peerPort, peer, owner);
                assertEquals(1, node.status().admittedPeerCount());

                var session =
                        new ZLinkServiceM6BWireCodec.RetiredSessionRouteFence(
                                ownerRid,
                                owner.lifecycleGeneration(),
                                "owner",
                                1,
                                RoutingId.from("session"),
                                1);
                var close = new ZLinkServiceM6BWireCodec.BoundSessionClose(1, "actor", 1, session);
                var completion =
                        node.requestBoundSessionClose(close, timeout).toCompletableFuture();
                try (var outgoing =
                                receiveCommand(
                                        peerPort,
                                        peer,
                                        ServiceRecord.BOUND_SESSION_CLOSE_FIELD_NUMBER);
                        var payload = Message.from("unexpected payload")) {
                    assertEquals(localRid, outgoing.source());
                    assertNotNull(outgoing.requestSequence());
                    assertEquals(
                            close.correlation(),
                            ZLinkJavaRawMeshNodeTesting.record(outgoing.frames().getFirst())
                                    .getBoundSessionClose()
                                    .getCorrelation());
                    var reply =
                            ZLinkServiceM6AWireCodec.encodeGenericReply(
                                    close.correlation(), withPayload ? List.of(payload) : null);
                    assertEquals(1, reply.size());
                    var record = ZLinkServiceM6AWireCodec.serviceMessages(reply);
                    assertEquals(withPayload, record.payload().hasRemaining());
                    peerPort.replyMessages(peer, localRid, outgoing.requestSequence(), reply);
                }
                awaitDecodeCompletion(port, router, completion);

                if (withPayload) {
                    var failure =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> completion.get(2, TimeUnit.SECONDS));
                    assertEquals(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            assertInstanceOf(ZLinkFrameworkException.class, failure.getCause())
                                    .kind());
                } else {
                    assertNull(completion.get(2, TimeUnit.SECONDS));
                }
            }
        }
    }

    private static ZLinkJavaRawServicePort.Inbound receiveCommand(
            ZLinkJavaRawServicePort peerPort, RouterSocket peer, int command) throws Exception {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        do {
            var record = receiveDecodeRecord(peerPort, peer);
            if (ZLinkJavaRawMeshNodeTesting.observedCommand(record.frames().getFirst())
                    == command) {
                return record;
            }
            record.close();
        } while (System.nanoTime() < deadline);
        throw new AssertionError("command " + command + " did not reach the peer");
    }

    private static void sendOneWaySealResult(
            ZLinkJavaRawServicePort peerPort,
            RouterSocket peer,
            RoutingId localRid,
            ZLinkJavaRawMeshNode node,
            ZLinkJavaRawServicePort port,
            RouterSocket router,
            byte[] frame)
            throws Exception {
        peerPort.send(peer, localRid, List.of(frame))
                .toCompletableFuture()
                .get(2, TimeUnit.SECONDS);
        var inbound = receiveDecodeRecord(port, router);
        assertNull(inbound.requestSequence());
        node.dispatch(inbound);
    }

    @Test
    void command44UsesOneWayInfrastructureDispatch() throws Exception {
        String endpoint = "inproc://jvm-m6c-session-route-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-m6c-target-owner");
        RoutingId sessionOwnerRid = RoutingId.from("jvm-m6c-session-owner");
        RoutingId sessionRid = RoutingId.from("jvm-m6c-session");
        var codec = new ZLinkServiceM6BWireCodec();
        var command =
                new ZLinkServiceM6BWireCodec.SessionRelocationRoute(
                        new ZLinkServiceM6BWireCodec.RelocationIdentity(1, 2),
                        new ZLinkServiceM6BWireCodec.RelocationCoordinatorFence(
                                "coordinator", 3, sourceRid, 4, "store-v5"),
                        ZLinkServiceM6BWireCodec.RelocationRole.TARGET,
                        new ZLinkServiceM6BWireCodec.ActorIdentity("actor", 6),
                        new ZLinkServiceM6BWireCodec.SessionOwnerFence(
                                sessionOwnerRid, 7, "session-owner", 8, sessionRid, 9),
                        ZLinkServiceM6BWireCodec.SessionRelocationRouteAction.COMMIT,
                        10,
                        11,
                        sourceRid,
                        12,
                        13);
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var sessionOwner = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-m6c-target-owner-" + System.nanoTime());
            sessionOwner.setRoutingId(sessionOwnerRid);
            sessionOwner.setBind(endpoint);
            AtomicInteger applicationDispatches = new AtomicInteger();
            sessionOwner.startDispatch(
                    record -> {
                        applicationDispatches.incrementAndGet();
                        record.close();
                    });
            sessionOwner.setSessionRelocationRouteHandler(
                    (actualSource, encoded) -> {
                        assertEquals(sourceRid, actualSource);
                        assertEquals(command, encoded);
                        return CompletableFuture.completedFuture(null);
                    });
            source.start();
            sessionOwner.start();
            source.connectPeer(endpoint, sessionOwnerRid);
            awaitAdmitted(source);

            source.sendSessionRelocationRoute(sessionOwnerRid, command)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            assertEquals(0, applicationDispatches.get());
        }
    }

    @Test
    void canonicalCutoverArrivesWithoutACoreRequestSequence() throws Exception {
        RoutingId sourceRid = RoutingId.from("cutover-core-source");
        RoutingId targetRid = RoutingId.from("cutover-core-target");
        byte[] golden = canonicalRelocationCommand(ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER);
        try (var context = Zlink.createContext();
                var sourcePort = new ZLinkJavaRawServicePort(context);
                var targetPort = new ZLinkJavaRawServicePort(context)) {
            var source = sourcePort.openRouter(sourceRid, true);
            var target = targetPort.openRouter(targetRid);
            targetPort.ensureReceivePollerRegistered(target);
            target.options().probe(true);
            var topology =
                    new ZLinkServiceTopologyRegistry(descriptor(sourceRid), sourcePort.stateLane());
            try (var node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "mesh",
                            sourcePort,
                            source,
                            descriptor(sourceRid),
                            topology,
                            java.util.Map.of(),
                            Runnable::run)) {
                String endpoint = "inproc://cutover-core-" + System.nanoTime();
                source.bind(endpoint);
                target.connect(endpoint);
                admitPeer(node, sourcePort, source, targetPort, target, descriptor(targetRid));
                assertEquals(1, node.status().admittedPeerCount());
                node.sendCanonicalRelocationControl(
                                targetRid,
                                new CanonicalRelocationPacket(
                                        ZLinkJavaRawMeshNodeTesting.record(golden), null))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
                while (true) {
                    try (var received = receiveDecodeRecord(targetPort, target)) {
                        byte[] head = received.frames().getFirst();
                        if (head.length == 0
                                || ZLinkJavaRawMeshNodeTesting.observedCommand(head)
                                        != ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER) continue;
                        assertEquals(sourceRid, received.source());
                        assertArrayEquals(golden, head);
                        assertNull(received.requestSequence());
                        break;
                    }
                }
            }
        }
    }

    @Test
    void infrastructureControlProgressesWhileApplicationDispatchIsBlocked() throws Exception {
        String endpoint = "inproc://jvm-infrastructure-control-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-infrastructure-source");
        RoutingId targetRid = RoutingId.from("jvm-infrastructure-target");
        byte[] cutover = canonicalRelocationCommand(ServiceRecord.RELOCATION_CUTOVER_FIELD_NUMBER);
        CountDownLatch applicationEntered = new CountDownLatch(1);
        CountDownLatch releaseApplication = new CountDownLatch(1);
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-infrastructure-source-" + System.nanoTime());
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.startDispatch(
                    record -> {
                        applicationEntered.countDown();
                        try {
                            releaseApplication.await(2, TimeUnit.SECONDS);
                        } catch (InterruptedException interrupted) {
                            Thread.currentThread().interrupt();
                        } finally {
                            record.close();
                        }
                    });
            CompletableFuture<byte[]> controlReceived = new CompletableFuture<>();
            target.setCanonicalRelocationControlHandler(
                    ZLinkJavaRawMeshNodeTesting.controlHandler(
                            (actualSource, command, payload) -> {
                                assertEquals(sourceRid, actualSource);
                                assertNull(payload);
                                controlReceived.complete(command.toByteArray());
                                return CompletableFuture.completedFuture(null);
                            }));
            source.start();
            target.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            try (Message packet = Message.from("application.block");
                    Message payload = Message.from(new byte[] {1})) {
                source.spotNode()
                        .sendToNode(targetRid, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            }
            assertTrue(applicationEntered.await(2, TimeUnit.SECONDS));

            source.sendCanonicalRelocationControl(
                            targetRid,
                            new CanonicalRelocationPacket(
                                    ZLinkJavaRawMeshNodeTesting.record(cutover), null))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
            assertEquals(
                    systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.decode(
                                    ByteBuffer.wrap(cutover))
                            .head(),
                    ByteBuffer.wrap(controlReceived.get(2, TimeUnit.SECONDS)));
        } finally {
            releaseApplication.countDown();
        }
    }

    @Test
    void ingressReservesPermitBeforeReceiveAndCapsEachBatch() throws Exception {
        String endpoint = "inproc://jvm-permit-before-receive-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-permit-source");
        RoutingId targetRid = RoutingId.from("jvm-permit-target");
        // One queued job reaches the job memory limit without pausing the sender, so the second
        // message always arrives and waits for a permit.
        var queue =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting
                        .withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(2),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                ZLinkApplicationJobQueue.JOB_OVERHEAD_BYTES);
        CountDownLatch firstEntered = new CountDownLatch(1);
        CountDownLatch releaseFirst = new CountDownLatch(1);
        CountDownLatch secondEntered = new CountDownLatch(1);
        AtomicInteger received = new AtomicInteger();
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = new ZLinkJavaRawMeshNode(context, "mesh")) {
            target.setApplicationJobQueue(queue);
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-permit-source-" + System.nanoTime());
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.startDispatch(
                    record -> {
                        int ordinal = received.incrementAndGet();
                        if (ordinal == 1) {
                            firstEntered.countDown();
                            try {
                                releaseFirst.await(2, TimeUnit.SECONDS);
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        } else {
                            secondEntered.countDown();
                        }
                        record.close();
                    });
            source.start();
            target.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            sendNodeMarker(source, targetRid, (byte) 1).get(2, TimeUnit.SECONDS);
            assertTrue(firstEntered.await(2, TimeUnit.SECONDS));
            sendNodeMarker(source, targetRid, (byte) 2).get(2, TimeUnit.SECONDS);
            long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
            while (queue.snapshot().capacityWaitCount() == 0) {
                assertTrue(System.nanoTime() < deadline, "the receiver did not wait for a permit");
                Thread.sleep(1);
            }
            assertEquals(1, queue.snapshot().permitsInUse());
            assertEquals(1, received.get());
            assertEquals(64, ZLinkJavaRawMeshNode.ingressBatchLimit());

            releaseFirst.countDown();
            assertTrue(secondEntered.await(2, TimeUnit.SECONDS));
        } finally {
            releaseFirst.countDown();
            queue.close();
        }
    }

    private static CompletableFuture<Void> sendNodeMarker(
            ZLinkJavaRawMeshNode source, RoutingId target, byte marker) {
        try (Message packet = Message.from("permit.test");
                Message payload = Message.from(new byte[] {marker})) {
            return source.spotNode()
                    .sendToNode(target, List.of(packet, payload))
                    .toCompletableFuture();
        }
    }

    @Test
    void messageFollowIsDeliveredAsInfrastructureWithoutApplicationDispatch() throws Exception {
        String endpoint = "inproc://jvm-message-follow-target-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-message-follow-source");
        RoutingId targetRid = RoutingId.from("jvm-message-follow-target");
        var route =
                new ZLinkServiceMessageFollowWireCodec.SpotRoute("spot", 7, targetRid, 9, 11, 13);
        var notice =
                new ZLinkServiceMessageFollowWireCodec.Notice(route, route, 1, 2, 1024, 17, 19, 0);
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-message-follow-source-" + System.nanoTime());
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            AtomicInteger applicationDispatches = new AtomicInteger();
            target.startDispatch(
                    record -> {
                        applicationDispatches.incrementAndGet();
                        record.close();
                    });
            CompletableFuture<ZLinkServiceMessageFollowWireCodec.Notice> received =
                    new CompletableFuture<>();
            target.setMessageFollowHandler(
                    (actualSource, actualNotice) -> {
                        assertEquals(sourceRid, actualSource);
                        received.complete(actualNotice);
                    });
            source.start();
            target.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            source.sendMessageFollow(targetRid, notice)
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);

            assertEquals(notice, received.get(2, TimeUnit.SECONDS));
            assertEquals(0, applicationDispatches.get());
        }
    }

    @Test
    void serviceValidatorChecksControlPayloadBytes() throws Exception {
        var liveness =
                ServiceWireV1.ServiceRecord.newBuilder()
                        .setLivenessProbe(ServiceWireV1.LivenessProbe.newBuilder().setProbeId(1))
                        .build();
        var data = ZLinkJavaRawMeshNodeTesting.record(canonicalRelocationCommand(31));
        byte[] relocationPayload = HexFormat.of().parseHex("7b226964223a317d");
        var relay = ZLinkJavaRawMeshNodeTesting.record(canonicalCommand("reply-relay-v2.json", 33));
        var relayWithPayload =
                relay.toBuilder()
                        .setReplyRelay(
                                relay.getReplyRelay().toBuilder()
                                        .setTerminalResult(
                                                ServiceWireV1.RequestTerminalResult
                                                        .REQUEST_TERMINAL_RESULT_OK)
                                        .clearFailureCode()
                                        .setPayloadDescriptor(
                                                ZLinkServiceM6AWireCodec.multipartDescriptor()))
                        .build();

        int operation = ServiceWireValidator.NO_CONTEXT;
        ZLinkServiceM6AWireCodec.validatePayload(liveness, 0, operation);
        ZLinkServiceM6AWireCodec.validatePayload(data, relocationPayload.length, operation);
        ZLinkServiceM6AWireCodec.validatePayload(relay, 0, operation);
        ZLinkServiceM6AWireCodec.validatePayload(relayWithPayload, 1, operation);
        ZLinkServiceM6AWireCodec.validatePayload(relayWithPayload, 0, operation);
        assertThrows(
                IllegalArgumentException.class,
                () -> ZLinkServiceM6AWireCodec.validatePayload(relay, 1, operation));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.serviceBytes(
                                java.util.Collections.nCopies(
                                        65, ZLinkServiceM6AWireCodec.encodeRecord(liveness))));
        assertThrows(
                IllegalArgumentException.class,
                () ->
                        ZLinkServiceM6AWireCodec.validatePayload(
                                data,
                                ServiceWireValidator.BOUNDS.applicationPayloadAbsoluteBytes + 1,
                                operation));
    }

    @Test
    void nodeSendUsesOnlyRawPublicBindingAndDispatchesOwnedParts() throws Exception {
        String endpoint = "inproc://jvm-m6a-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6a-left");
        RoutingId rightRid = RoutingId.from("jvm-m6a-right");
        try (var context = Zlink.createContext();
                var left = meshNode(context);
                var right = meshNode(context)) {
            context.options().autoHwmEnabled(false);
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6a-right-" + System.nanoTime());
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);
            awaitAdmitted(right);

            CompletableFuture<ZLinkMeshDispatchRecord> received = new CompletableFuture<>();
            AtomicReference<CompletableFuture<ZLinkMeshDispatchRecord>> nextDispatch =
                    new AtomicReference<>(received);
            left.startDispatch(
                    record -> {
                        if (!nextDispatch.get().complete(record)) {
                            record.close();
                        }
                    });
            Message packet = Message.from("packet");
            Message payload = Message.from(new byte[] {1, 2, 3});
            try {
                right.spotNode()
                        .sendToNode(leftRid, List.of(packet, payload))
                        .toCompletableFuture()
                        .get(2, TimeUnit.SECONDS);
            } finally {
                packet.close();
                payload.close();
            }

            ZLinkMeshDispatchRecord record = received.get(2, TimeUnit.SECONDS);
            try {
                assertEquals(RecordKind.NODE_SEND, record.receive().kind());
                assertEquals(rightRid, record.receive().sourceNodeRid());
                assertEquals("application/json", record.receive().contentType());
                assertEquals("packet", record.parts().getFirst().toUtf8String());
                assertArrayEquals(new byte[] {1, 2, 3}, record.parts().get(1).toByteArray());
                assertEquals(
                        0L, context.coreHwmBudgetSnapshot().outstandingApplicationLeaseCount());
            } finally {
                record.close();
            }
            assertEquals(0L, context.coreHwmBudgetSnapshot().outstandingApplicationLeaseCount());
            CompletableFuture<ZLinkMeshDispatchRecord> progressed = new CompletableFuture<>();
            nextDispatch.set(progressed);
            sendNodePayload(right, leftRid, new byte[] {4});
            try (ZLinkMeshDispatchRecord next = progressed.get(2, TimeUnit.SECONDS)) {
                assertEquals(RecordKind.NODE_SEND, next.receive().kind());
            }
        }
    }

    private static void closeCompletedRecord(CompletableFuture<ZLinkMeshDispatchRecord> future) {
        if (!future.isDone() || future.isCompletedExceptionally()) {
            return;
        }
        ZLinkMeshDispatchRecord record = future.getNow(null);
        if (record != null) {
            record.close();
        }
    }

    private static void sendNodePayload(
            ZLinkJavaRawMeshNode source, RoutingId targetRid, byte[] payloadBytes)
            throws Exception {
        try (Message packet = Message.from("hwm.packet");
                Message payload = Message.from(payloadBytes)) {
            source.spotNode()
                    .sendToNode(targetRid, List.of(packet, payload))
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS);
        }
    }

    @Test
    void channelRequestUsesOnlyTheCallerRegistryAndKeepsItsEnvelopeIdentity() throws Exception {
        String endpoint = "inproc://jvm-single-operation-" + System.nanoTime();
        RoutingId targetRid = RoutingId.from("single-operation-target");
        try (var context = Zlink.createContext();
                var target = meshNode(context);
                var source = meshNode(context);
                var caller =
                        new systems.zlink.framework.runtime.internal.service
                                .ZLinkServiceOperationRegistry()) {
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.addChannel("orders");
            target.setChannelWeight("orders", 100);
            source.setRoutingId(RoutingId.from("single-operation-source"));
            source.setBind("inproc://jvm-single-operation-source-" + System.nanoTime());
            target.start();
            source.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);
            CompletableFuture<ZLinkMeshDispatchRecord> incoming = new CompletableFuture<>();
            target.startDispatch(incoming::complete);
            var id =
                    systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds
                            .next();
            var header =
                    systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.create(
                            1,
                            "orders",
                            "request",
                            "application/json",
                            null,
                            java.util.Map.of(),
                            null,
                            id);
            try (Message encodedHeader =
                            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                                    .encodeHeader(header);
                    Message body = Message.from("request")) {
                var result =
                        source.spotNode()
                                .requestToChannel(
                                        "orders",
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(encodedHeader, body),
                                        Duration.ofSeconds(2),
                                        caller,
                                        id,
                                        null)
                                .toCompletableFuture();
                try (var record = incoming.get(2, TimeUnit.SECONDS)) {
                    assertEquals(1, caller.pendingCount());
                    var meshRegistry = source.operationRegistry();
                    assertEquals(
                            0,
                            meshRegistry.pendingCount(),
                            "the service node must not register the channel operation again");
                    assertEquals(
                            header.correlationId(),
                            systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
                                    .decodeHeader(record.parts().getFirst(), false)
                                    .correlationId());
                    try (Message reply = Message.from("reply")) {
                        record.reply(List.of(reply));
                    }
                }
                try (var reply = result.get(2, TimeUnit.SECONDS)) {
                    assertEquals("reply", reply.parts().getFirst().toUtf8String());
                    assertEquals(0, caller.pendingCount());
                }
            }
        }
    }

    @Test
    void nodeRequestCompletesExactlyOnceThroughFrameworkReply() throws Exception {
        String endpoint = "inproc://jvm-m6a-request-" + System.nanoTime();
        RoutingId leftRid = RoutingId.from("jvm-m6a-request-left");
        RoutingId rightRid = RoutingId.from("jvm-m6a-request-right");
        try (var context = Zlink.createContext();
                var left = meshNode(context);
                var right = meshNode(context)) {
            left.setRoutingId(leftRid);
            left.setBind(endpoint);
            right.setRoutingId(rightRid);
            right.setBind("inproc://jvm-m6a-request-right-" + System.nanoTime());
            left.start();
            right.start();
            right.connectPeer(endpoint, leftRid);
            awaitAdmitted(right);
            left.startDispatch(
                    record -> {
                        try (record;
                                Message packet = Message.from("reply");
                                Message payload = Message.from(new byte[] {9, 8, 7})) {
                            assertEquals(RecordKind.NODE_REQUEST, record.receive().kind());
                            assertNotNull(record.receive().applicationCorrelation());
                            record.reply(List.of(packet, payload));
                        }
                    });

            CompletableFuture<ZLinkBackendReceived> completed = new CompletableFuture<>();
            try (Message packet = Message.from("request");
                    Message payload = Message.from(new byte[] {1})) {
                completed =
                        right.spotNode()
                                .requestToNode(
                                        leftRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(2),
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture();
            }

            try (ZLinkBackendReceived reply = completed.get(2, TimeUnit.SECONDS)) {
                assertEquals(ZLinkBackendRequestResult.OK, reply.result());
                assertEquals(2, reply.parts().size());
                assertEquals("reply", reply.parts().getFirst().toUtf8String());
                assertArrayEquals(new byte[] {9, 8, 7}, reply.parts().get(1).toByteArray());
            }
        }
    }

    @Test
    void boundActorRequestDecodesOneFrameTerminalError() throws Exception {
        String endpoint = "inproc://jvm-m6a-bound-error-" + System.nanoTime();
        RoutingId sourceRid = RoutingId.from("jvm-m6a-bound-error-source");
        RoutingId targetRid = RoutingId.from("jvm-m6a-bound-error-target");
        try (var context = Zlink.createContext();
                var source = meshNode(context);
                var target = meshNode(context)) {
            source.setRoutingId(sourceRid);
            source.setBind("inproc://jvm-m6a-bound-error-source-" + System.nanoTime());
            target.setRoutingId(targetRid);
            target.setBind(endpoint);
            target.setPeerAuthorityResolver(
                    (meshName, candidateRid, candidateGeneration) ->
                            CompletableFuture.completedFuture(
                                    Optional.of(
                                            new ZLinkInternalMeshNode.PeerAuthorityFence(
                                                    candidateRid,
                                                    candidateGeneration,
                                                    "test-owner",
                                                    1))));
            source.start();
            target.start();
            source.connectPeer(endpoint, targetRid);
            awaitAdmitted(source);

            var actor = new ZLinkBackendActorRef(targetRid, "missing-bound-actor", 1);
            source.spotNode().rememberActorAuthority(actor, 1, 1, target.lifecycleGeneration());
            CompletionStage<List<Message>> request;
            try (Message payload = Message.from("bound-request")) {
                request =
                        source.requestBoundActorAsync(
                                actor,
                                RoutingId.from("bound-session"),
                                1,
                                1,
                                1,
                                List.of(payload),
                                Duration.ofSeconds(2));
            }

            var failure =
                    assertThrows(
                            ExecutionException.class,
                            () -> request.toCompletableFuture().get(2, TimeUnit.SECONDS));
            //  The bound-Actor reply decode now classifies the carried
            //  terminal via the ownership-aware translator (spec
            //  32-framework-error-model:83-118) instead of surfacing the raw
            //  ZlinkRequestException; the original transport exception is
            //  preserved as the cause for terminal-shape probes.
            assertTrue(
                    failure.getCause()
                            instanceof systems.zlink.framework.errors.ZLinkFrameworkException);
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.NOT_FOUND,
                    ((systems.zlink.framework.errors.ZLinkFrameworkException) failure.getCause())
                            .kind());
            assertTrue(failure.getCause().getCause() instanceof ZlinkRequestException);
            assertEquals(
                    RequestResult.NOT_FOUND,
                    ((ZlinkRequestException) failure.getCause().getCause()).getResult());
        }
    }

    @Test
    void nodeReplyRefreshesLivenessWhileApplicationReceiveIsPaused() throws Exception {
        String suffix = Long.toString(System.nanoTime());
        RoutingId requesterRid = RoutingId.from("receipt-requester");
        RoutingId replierRid = RoutingId.from("receipt-replier");
        try (var context = Zlink.createContext();
                var queue =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null));
                var requester = meshNode(context);
                var replier = meshNode(context)) {
            requester.setApplicationJobQueue(queue);
            requester.setRoutingId(requesterRid);
            requester.setBind("inproc://receipt-requester-" + suffix);
            replier.setRoutingId(replierRid);
            replier.setBind("inproc://receipt-replier-" + suffix);
            requester.start();
            replier.start();
            requester.connectPeer("inproc://receipt-replier-" + suffix, replierRid);
            awaitAdmitted(requester);
            replier.startDispatch(
                    record -> {
                        try (record;
                                Message reply = Message.from("reply")) {
                            record.reply(List.of(reply));
                        }
                    });
            var owner = requester.liveness;
            try (var held =
                            queue.acquire(
                                            systems.zlink.framework.runtime.internal.dispatch
                                                    .ZLinkApplicationJobQueue.Origin.REMOTE)
                                    .toCompletableFuture()
                                    .get(2, TimeUnit.SECONDS);
                    Message packet = Message.from("request");
                    Message payload = Message.from(new byte[] {1})) {
                // One queued job at the job memory limit stops the Application lane.
                held.setPayloadBytes(queue.jobMemoryLimitBytes());
                held.queued();
                assertEquals(
                        systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState
                                .PAUSED,
                        queue.snapshot().pressureState());
                long submittedAt = System.nanoTime();
                try (var reply =
                        requester
                                .spotNode()
                                .requestToNode(
                                        replierRid,
                                        MetadataFrame.getDefaultInstance(),
                                        List.of(packet, payload),
                                        Duration.ofSeconds(2),
                                        null,
                                        null,
                                        null)
                                .toCompletableFuture()
                                .get(2, TimeUnit.SECONDS)) {
                    assertEquals(ZLinkBackendRequestResult.OK, reply.result());
                    assertEquals("reply", reply.parts().getFirst().toUtf8String());
                    assertEquals(
                            systems.zlink.framework.monitoring.ZLinkApplicationJobQueuePressureState
                                    .PAUSED,
                            queue.snapshot().pressureState());
                    assertTrue(
                            owner.tick(submittedAt + Duration.ofSeconds(15).toNanos())
                                    .timedOutNodes()
                                    .isEmpty());
                }
            }
        }
    }

    // Production wires the host Application Job Queue onto every mesh node
    // (ZLinkMeshNodeRuntime.start). These tests drive the raw node directly,
    // so application dispatch (drainApplicationMailbox) silently no-ops until
    // the queue is set. Build a node with the queue attached, mirroring the
    // production wiring.
    private static ZLinkJavaRawMeshNode meshNode(Context context) {
        ZLinkJavaRawMeshNode node = new ZLinkJavaRawMeshNode(context, "mesh");
        node.setApplicationJobQueue(
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.empty(),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null)));
        return node;
    }

    static MeshPeerEntry awaitAdmitted(ZLinkJavaRawMeshNode node) throws InterruptedException {
        return awaitState(node, MeshPeerState.ADMITTED);
    }

    static byte[] canonicalRelocationCommand(int command) throws Exception {
        return canonicalCommand("relocation-control-v2.json", command);
    }

    private static byte[] canonicalCommand(String file, int command) throws Exception {
        Path fixture = ZLinkWireFiles.golden(file);
        var canonical = new ObjectMapper().readTree(Files.readString(fixture)).path("canonical");
        for (var entry : canonical) {
            byte[] head = HexFormat.of().parseHex(entry.path("framesHex").get(0).asText());
            if (ServiceWireV1.ServiceRecord.parseFrom(head).getCommandCase().getNumber()
                    == command) {
                return systems.zlink.framework.testfixtures.ZLinkWireFiles.serviceRecord(head);
            }
        }
        throw new IllegalStateException(
                "canonical command " + command + " is unavailable in " + file);
    }

    private static MeshPeerEntry awaitState(ZLinkJavaRawMeshNode node, MeshPeerState state)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (System.nanoTime() < deadline) {
            Optional<MeshPeerEntry> matched =
                    node.peers().stream().filter(peer -> peer.state() == state).findFirst();
            if (matched.isPresent()) {
                return matched.orElseThrow();
            }
            Thread.sleep(1);
        }
        throw new AssertionError("peer state was not observed: " + state);
    }

    private static void awaitIntentClosed(ZLinkJavaRawMeshNode node, long intent) throws Exception {
        // ERROR and endpoint-only fixtures do not expose a CLOSED peer row.
        // Observe the same terminal fact that replacePeerConnection reads.
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (!node.peerIntentIsClosed(intent)) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("peer intent close was not observed");
            }
            Thread.sleep(1);
        }
    }

    private static void awaitTransport(ZLinkJavaRawMeshNode node, String endpoint)
            throws InterruptedException {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        boolean live = node.hasLivePeerIntent(endpoint);
        while (!live && System.nanoTime() < deadline) {
            Thread.onSpinWait();
            live = node.hasLivePeerIntent(endpoint);
        }
        assertTrue(live);
    }

    private static void awaitTransportClosed(ZLinkJavaRawMeshNode node, String endpoint) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        boolean live = node.hasLivePeerIntent(endpoint);
        while (live && System.nanoTime() < deadline) {
            Thread.onSpinWait();
            live = node.hasLivePeerIntent(endpoint);
        }
        assertFalse(live);
    }

    private static void awaitPeerIntentClose(ZLinkJavaRawMeshNode node, long intent) {
        long deadline = System.nanoTime() + Duration.ofSeconds(2).toNanos();
        while (node.isPeerConnectionClosing(intent) && System.nanoTime() < deadline) {
            Thread.onSpinWait();
        }
        assertFalse(node.isPeerConnectionClosing(intent));
    }
}
