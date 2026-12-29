package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.streams.ZLinkStreamBoundPushTestFixture;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import zlink.framework.service.v1.ServiceWireV1.ServiceRecord;

import java.nio.ByteBuffer;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkBoundSessionPushIngressTest {
    private static final RoutingId SOURCE = RoutingId.from("dst");

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 255})
    void canonicalHeadReachesTheSessionOwnerAndMatchesOutboundBytes(int channel) {
        var head = ZLinkBoundSessionPushGolden.canonical(goldenName(channel));
        try (var frame = streamFrame(false)) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(frame));
            var command =
                    new ZLinkServiceM6BWireCodec.BoundSessionSend(
                            new ZLinkServiceM6BWireCodec.ActorRouteFence(
                                    new ZLinkBackendActorRef(SOURCE, "actor-a", 1), 2, 3, 4),
                            5,
                            channel);
            withNode(
                    node -> {
                        var deliveries = new AtomicInteger();
                        node.setBoundSessionSendHandler(
                                (source, generation, received, body, traceDrops) -> {
                                    assertEquals(command, received);
                                    assertArrayEquals(payload.payload(), body.payload());
                                    deliveries.incrementAndGet();
                                    return CompletableFuture.completedFuture(true);
                                });
                        dispatch(node, multipartHead(head), List.of(frame));
                        assertEquals(1, deliveries.get());
                    });
            var record =
                    ZLinkRouteMeshApplicationWire.boundSession(
                            command.actor(),
                            command.expectedBindingGeneration(),
                            command.channel());
            var golden = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(head));
            var wireHead = record.toBuilder();
            wireHead.getBoundSessionSendBuilder()
                    .setPayloadDescriptor(golden.getBoundSessionSend().getPayloadDescriptor());
            assertArrayEquals(head, wireHead.build().toByteArray());
            var encoded = ZLinkRouteMeshApplicationWire.bytes(record, List.of(frame));
            assertEquals(1, encoded.size());
            var ranges = ZLinkServiceM6AWireCodec.serviceBytes(encoded);
            assertEquals(java.nio.ByteBuffer.wrap(multipartHead(head)), ranges.head());
            assertEquals(ByteBuffer.wrap(payload.payload()), ranges.payload());
        }
    }

    @ParameterizedTest(name = "{0}")
    @org.junit.jupiter.params.provider.MethodSource("malformedGoldenHeads")
    void malformedGoldenHeadReportsOneProtocolError(String name, byte[] head) throws Exception {
        try (var frame = streamFrame(false)) {
            assertOneProtocolError(asSentHead(head), List.of(frame));
        }
    }

    private static java.util.stream.Stream<org.junit.jupiter.params.provider.Arguments>
            malformedGoldenHeads() {
        return ZLinkBoundSessionPushGolden.malformed().stream()
                .map(
                        entry ->
                                org.junit.jupiter.params.provider.Arguments.of(
                                        entry.name(), entry.bytes()));
    }

    @ParameterizedTest
    @ValueSource(ints = {-1, 0})
    void pushWithTwoFramesReportsOneProtocolError(int channel) throws Exception {
        try (var frame = streamFrame(false)) {
            assertOneProtocolError(goldenHead(channel), List.of(frame, frame));
        }
    }

    @Test
    void reliablePushWithOneNonStreamPartReportsOneProtocolError() throws Exception {
        try (var part = Message.from("first-push")) {
            assertOneProtocolError(goldenHead(-1), List.of(part));
        }
    }

    @Test
    void compressedUnreliablePushReportsOneProtocolError() throws Exception {
        try (var frame = streamFrame(true)) {
            assertOneProtocolError(goldenHead(0), List.of(frame));
        }
    }

    private static void assertOneProtocolError(byte[] head, List<Message> frames) throws Exception {
        var marker = new Object();
        var reports = new java.util.concurrent.LinkedBlockingQueue<Object>();
        var logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getParameters() == null || record.getParameters().length == 0)
                            return;
                        var first = record.getParameters()[0];
                        if (first == marker
                                || (SOURCE.equals(first)
                                        && record.getMessage().startsWith("ProtocolError:"))) {
                            reports.add(first);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try {
            var deliveries = new AtomicInteger();
            withNode(
                    node -> {
                        node.setBoundSessionSendHandler(
                                (source, generation, command, payload, traceDrops) -> {
                                    deliveries.incrementAndGet();
                                    return CompletableFuture.completedFuture(true);
                                });
                        dispatch(node, head, frames);
                    });
            systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryOwner.logParameters(
                    null,
                    logger,
                    java.util.logging.Level.WARNING,
                    "End of protocol error test",
                    marker);
            assertEquals(SOURCE, reports.poll(5, TimeUnit.SECONDS), "missing protocol error");
            assertEquals(marker, reports.poll(5, TimeUnit.SECONDS), "duplicate protocol error");
            assertEquals(0, deliveries.get());
        } finally {
            logger.removeHandler(observer);
        }
    }

    @Test
    void physicalRefusalIsTracedOnlyForRemoteIngress() {
        try (var fixture = new ZLinkStreamBoundPushTestFixture();
                var frame = streamFrame(false)) {
            var sessionRid = RoutingId.from("session");
            var attempted = new AtomicInteger();
            var stream =
                    (ZLinkBackendStreamSocket)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    getClass().getClassLoader(),
                                    new Class<?>[] {ZLinkBackendStreamSocket.class},
                                    (proxy, method, args) -> {
                                        assertEquals("sendBoundSessionPushAsync", method.getName());
                                        attempted.incrementAndGet();
                                        return CompletableFuture.failedFuture(
                                                new ZlinkSubmitException(
                                                        SubmitResult.NOT_SUPPORTED));
                                    });
            var owner =
                    new ZLinkSessionActorsRuntime(stream, sessionRid, null, null, ignored -> {});
            fixture.index
                    .forSession(owner, () -> true, stream, sessionRid)
                    .publish("actor-a", 1, 5, 1, 1)
                    .toCompletableFuture()
                    .join();
            withNode(
                    node -> {
                        node.setRoutingId(RoutingId.from("session-owner"));
                        var completion =
                                new java.util.concurrent.atomic.AtomicReference<
                                        java.util.concurrent.CompletionStage<Boolean>>();
                        node.setBoundSessionSendHandler(
                                (source, generation, header, payload, traceDrops) -> {
                                    var result =
                                            fixture.runtime.handleBoundSessionSend(
                                                    source,
                                                    generation,
                                                    header,
                                                    payload,
                                                    traceDrops);
                                    completion.set(result);
                                    return result;
                                });
                        var binding =
                                new ZLinkJavaRawSpotNode.ActorSessionBinding(
                                        node.routingId(),
                                        2,
                                        "owner",
                                        1,
                                        sessionRid,
                                        new ZLinkBackendActorRef(SOURCE, "actor-a", 1),
                                        2,
                                        5,
                                        3,
                                        4,
                                        true);
                        var local =
                                systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls
                                        .adaptBoundSession(
                                                node.sendBoundSession(binding, List.of(frame), 0),
                                                0);
                        var localFailure =
                                assertThrows(
                                        java.util.concurrent.CompletionException.class,
                                        local.toCompletableFuture()::join);
                        assertEquals(
                                systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                        .INVALID_OPERATION,
                                ((systems.zlink.framework.errors.ZLinkFrameworkException)
                                                localFailure.getCause())
                                        .kind());
                        long localTraces = fixture.flow.tracedCount();
                        completion.set(null);
                        dispatch(node, goldenHead(0), List.of(frame));
                        var remoteFailure =
                                assertThrows(
                                        java.util.concurrent.CompletionException.class,
                                        completion.get().toCompletableFuture()::join);
                        assertEquals(
                                SubmitResult.NOT_SUPPORTED,
                                ((ZlinkSubmitException) remoteFailure.getCause()).getResult());
                        org.junit.jupiter.api.Assertions.assertAll(
                                () -> assertEquals(0, localTraces, "same-node refusal"),
                                () ->
                                        assertEquals(
                                                1,
                                                fixture.flow.tracedCount() - localTraces,
                                                "remote one-way refusal"),
                                () -> assertEquals(2, attempted.get()));
                    });
        }
    }

    @Test
    void staleSameNodePushIsUnavailableWithOneStaleTargetTrace() throws Exception {
        var traces = new LinkedBlockingQueue<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().contains(" actor=retired-actor")) {
                            traces.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try (var fixture = new ZLinkStreamBoundPushTestFixture();
                var frame = streamFrame(false)) {
            withNode(
                    node -> {
                        node.setRoutingId(RoutingId.from("session-owner"));
                        node.setBoundSessionSendHandler(fixture.runtime::handleBoundSessionSend);
                        var binding =
                                new ZLinkJavaRawSpotNode.ActorSessionBinding(
                                        node.routingId(),
                                        2,
                                        "owner",
                                        1,
                                        RoutingId.from("session"),
                                        new ZLinkBackendActorRef(SOURCE, "retired-actor", 1),
                                        2,
                                        5,
                                        3,
                                        4,
                                        true);
                        var submission =
                                ZLinkOneWayCalls.adaptBoundSession(
                                        node.sendBoundSession(binding, List.of(frame), 0), 0);
                        var failure =
                                assertThrows(
                                        CompletionException.class,
                                        submission.toCompletableFuture()::join);
                        assertEquals(
                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                ((ZLinkFrameworkException) failure.getCause()).kind());
                        assertEquals(1, fixture.flow.tracedCount(), "same-node stale binding");
                    });
            var trace = traces.poll(5, TimeUnit.SECONDS);
            assertNotNull(trace);
            assertTrue(trace.contains(" reason=stale_target"), trace);
        } finally {
            logger.removeHandler(observer);
        }
    }

    private static byte[] goldenHead(int channel) {
        return multipartHead(ZLinkBoundSessionPushGolden.canonical(goldenName(channel)));
    }

    private static String goldenName(int channel) {
        return switch (channel) {
            case -1 -> "reliable";
            case 0 -> "unreliableChannel0";
            case 255 -> "unreliableChannel255";
            default -> throw new AssertionError("Unknown golden channel " + channel);
        };
    }

    // A reject head that is itself a canonical record differs from a sent one only by its
    // golden payload descriptor; give it the multipart descriptor this test's STREAM payload
    // uses, so the case fails for the field it names. Byte-level rejects (trailing bytes) stay
    // as they are.
    private static byte[] asSentHead(byte[] golden) {
        ServiceRecord parsed;
        try {
            parsed = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(golden));
        } catch (RuntimeException unparsable) {
            return golden;
        }
        return java.util.Arrays.equals(parsed.toByteArray(), golden)
                ? multipartHead(golden)
                : golden;
    }

    private static byte[] multipartHead(byte[] golden) {
        var record = ZLinkServiceM6AWireCodec.parseHead(ByteBuffer.wrap(golden)).toBuilder();
        record.getBoundSessionSendBuilder()
                .setPayloadDescriptor(ZLinkServiceM6AWireCodec.multipartDescriptor());
        return record.build().toByteArray();
    }

    private static Message streamFrame(boolean compressed) {
        var flags =
                compressed
                        ? EnumSet.of(ZLinkStreamHeaderFlag.PAYLOAD_COMPRESSED)
                        : EnumSet.noneOf(ZLinkStreamHeaderFlag.class);
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        flags,
                        Optional.empty(),
                        "Event",
                        Map.of());
        return Message.from(ZLinkStreamFrameCodec.encode(header, new byte[] {1}));
    }

    private static void withNode(Consumer<ZLinkJavaRawMeshNode> test) {
        var local = descriptor(RoutingId.from("session-owner"));
        var topology = new ZLinkServiceTopologyRegistry(local);
        topology.admit(descriptor(SOURCE), "0", ServiceRecord.HELLO_FIELD_NUMBER);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var node =
                        ZLinkJavaRawMeshNodeTesting.create(
                                "mesh", port, null, local, topology, Map.of(), Runnable::run)) {
            test.accept(node);
        }
    }

    private static void dispatch(ZLinkJavaRawMeshNode node, byte[] head, List<Message> parts) {
        var received =
                new Received(
                        SOURCE,
                        new Message[] {
                            Message.from(
                                    systems.zlink.framework.testfixtures.ZLinkWireFiles
                                            .serviceRecord(
                                                    head,
                                                    ZLinkServiceM6AWireCodec
                                                            .encodeFrameworkMultipart(parts)
                                                            .payload()))
                        });
        try (var inbound = new ZLinkJavaRawServicePort.Inbound(SOURCE, null, received)) {
            node.dispatch(inbound);
        }
    }

    private static ZLinkServiceNodeDescriptor descriptor(RoutingId rid) {
        return new ZLinkServiceNodeDescriptor(
                "mesh",
                rid,
                2,
                1,
                "inproc://" + rid,
                List.of(),
                ZLinkServiceNodeDescriptor.State.SERVING,
                ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                1,
                List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                1,
                1,
                0,
                0,
                0);
    }
}
