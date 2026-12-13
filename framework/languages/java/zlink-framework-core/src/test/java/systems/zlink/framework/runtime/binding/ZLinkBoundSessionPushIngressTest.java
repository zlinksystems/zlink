package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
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
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.service.ZLinkBoundSessionPushCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.protocol.ServiceWireConstants;
import systems.zlink.framework.runtime.streams.ZLinkStreamBoundPushTestFixture;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;

import java.util.EnumSet;
import java.util.HexFormat;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkBoundSessionPushIngressTest {
    private static final RoutingId SOURCE = RoutingId.from("dst");
    // wire golden/bound-session-send-v1.json. The prefix ends immediately before flags.
    private static final String PREFIX = "5a4d0124";
    private static final String FENCE =
            "076163746f722d610000000000000001036473740000000000000002"
                    + "00000000000000030000000000000004";
    private static final String BINDING = "0000000000000005";

    @ParameterizedTest
    @ValueSource(ints = {-1, 0, 255})
    void canonicalHeadReachesTheSessionOwnerAndMatchesOutboundBytes(int channel) {
        var head = goldenHead(channel);
        try (var frame = streamFrame(false)) {
            var payload = ZLinkServiceM6AWireCodec.encodeFrameworkMultipart(List.of(frame));
            var command =
                    new ZLinkBoundSessionPushCodec.Header(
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
                        dispatch(node, head, List.of(frame));
                        assertEquals(1, deliveries.get());
                    });
            var encoded = ZLinkBoundSessionPushCodec.encode(command, payload);
            assertArrayEquals(head, encoded.getFirst());
            assertArrayEquals(
                    ZLinkServiceM6AWireCodec.encodeFrameworkMultipartFrame(List.of(frame)),
                    encoded.getLast());
        }
    }

    @Test
    void malformedGoldenHeadsAndUnreliableStreamFramesReportProtocolErrors() throws Exception {
        // The seven malformed heads in wire golden/bound-session-send-v1.json.
        List<String> malformed =
                List.of(
                        "20" + FENCE + BINDING,
                        "30" + FENCE + BINDING + "07",
                        "01" + FENCE + BINDING,
                        "10" + FENCE + BINDING,
                        "00" + FENCE + BINDING + "07",
                        "10" + FENCE + BINDING + "0708",
                        "10" + FENCE + "0000000000000000" + "07");
        var reports = new CountDownLatch(malformed.size() + 2);
        var logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().startsWith("ProtocolError:")
                                && record.getParameters() != null
                                && SOURCE.equals(record.getParameters()[0])) {
                            reports.countDown();
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try (var frame = streamFrame(false);
                var compressed = streamFrame(true)) {
            withNode(
                    node -> {
                        node.setBoundSessionSendHandler(
                                (source, generation, command, payload, traceDrops) -> {
                                    throw new AssertionError(
                                            "malformed push reached the Session owner");
                                });
                        for (String tail : malformed) {
                            dispatch(node, HexFormat.of().parseHex(PREFIX + tail), List.of(frame));
                        }
                        dispatch(node, goldenHead(0), List.of(frame, frame));
                        dispatch(node, goldenHead(0), List.of(compressed));
                    });
            assertTrue(
                    reports.await(5, TimeUnit.SECONDS),
                    () -> "missing protocol errors: " + reports.getCount());
        } finally {
            logger.removeHandler(observer);
        }
    }

    @Test
    void reliablePushWithTwoFramesReportsProtocolError() throws Exception {
        var reports = new CountDownLatch(1);
        var deliveries = new AtomicInteger();
        var logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        Handler observer =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record.getMessage().startsWith("ProtocolError:")
                                && record.getParameters() != null
                                && SOURCE.equals(record.getParameters()[0])) {
                            reports.countDown();
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(observer);
        try (var frame = streamFrame(false)) {
            withNode(
                    node -> {
                        node.setBoundSessionSendHandler(
                                (source, generation, command, payload, traceDrops) -> {
                                    deliveries.incrementAndGet();
                                    return CompletableFuture.completedFuture(true);
                                });
                        dispatch(node, goldenHead(-1), List.of(frame, frame));
                    });
            assertEquals(
                    0, deliveries.get(), "a two-frame reliable push reached the Session owner");
            assertTrue(reports.await(5, TimeUnit.SECONDS), "missing protocol error");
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
            var owner = new ZLinkSessionActorsRuntime(stream, sessionRid, null, null);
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

    private static byte[] goldenHead(int channel) {
        String suffix = channel < 0 ? "" : HexFormat.of().toHexDigits((byte) channel);
        return HexFormat.of()
                .parseHex(PREFIX + (channel < 0 ? "00" : "10") + FENCE + BINDING + suffix);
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
        topology.admit(descriptor(SOURCE), "0", ServiceWireConstants.COMMAND_HELLO);
        try (var context = Zlink.createContext();
                var port = new ZLinkJavaRawServicePort(context);
                var node =
                        ZLinkJavaRawMeshNodeTesting.create(
                                "mesh", port, null, local, topology, Map.of(), Runnable::run)) {
            test.accept(node);
        }
    }

    private static void dispatch(ZLinkJavaRawMeshNode node, byte[] head, List<Message> parts) {
        try (var inbound =
                new ZLinkJavaRawServicePort.Inbound(
                        SOURCE,
                        null,
                        List.of(
                                head,
                                ZLinkServiceM6AWireCodec.encodeFrameworkMultipartFrame(parts)),
                        new Received())) {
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
