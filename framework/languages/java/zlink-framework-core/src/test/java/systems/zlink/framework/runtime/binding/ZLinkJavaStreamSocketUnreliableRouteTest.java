package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventFlags;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamRoute;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

import java.lang.reflect.Proxy;
import java.nio.ByteBuffer;
import java.time.Duration;
import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/** Unreliable sends choose their path from the connection's route (stream-connector spec 5.1). */
final class ZLinkJavaStreamSocketUnreliableRouteTest {
    private static final RoutingId PEER = RoutingId.from("peer");

    /** What Core's unreliable submit received for one send. */
    private record CoreSubmit(int channel, int generation, byte[] header, byte[] body) {}

    private static final class Admission implements FrameworkStreamOperations.Access {
        final AtomicInteger reliable = new AtomicInteger();
        final List<CoreSubmit> unreliable = new ArrayList<>();
        volatile boolean accept = true;

        @Override
        public CompletionStage<Void> send(
                StreamSocket socket, RoutingId rid, List<Message> parts, Duration timeout) {
            reliable.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public boolean sendUnreliable(
                StreamSocket socket, RoutingId rid, int channel, int generation,
                int headerLength, ByteBuffer body) {
            byte[] bytes = new byte[body.remaining()];
            body.duplicate().get(bytes);
            unreliable.add(new CoreSubmit(channel, generation,
                    java.util.Arrays.copyOf(bytes, headerLength),
                    java.util.Arrays.copyOfRange(bytes, headerLength, bytes.length)));
            return accept;
        }
    }

    private static ZLinkStreamHeader send(String name) {
        return new ZLinkStreamHeader(ZLinkStreamMessageKind.SEND, ZLinkStreamCodec.RAW,
                null, Optional.empty(), name, Map.of());
    }

    /** Delivers one ConnectionReady event the way Core's monitor reports it. */
    static List<MonitorEventType> ready(
            ZLinkJavaStreamSocket stream, RoutingId rid, String localEndpoint) {
        var events = new ArrayDeque<ZLinkBackendSocketMonitorEvent>();
        events.add(new ZLinkBackendSocketMonitorEvent(
                MonitorEventType.CONNECTION_READY.name(), Optional.of(rid), localEndpoint, "",
                MonitorEventFlags.CONNECTION_READY_EDGE.mask()));
        var delivered = new ArrayList<MonitorEventType>();
        var monitorType = ZLinkBackendSocketMonitor.class;
        var monitor = (ZLinkBackendSocketMonitor) Proxy.newProxyInstance(
                monitorType.getClassLoader(), new Class<?>[] {monitorType},
                (proxy, method, args) -> switch (method.getName()) {
                    case "isClosed" -> events.isEmpty();
                    case "waitForReadable" -> true;
                    case "recvDontWait" -> events.remove();
                    default -> throw new AssertionError(method.getName());
                });
        ZLinkBackendStreamErrorHandler handler = (peer, event, code, message) -> delivered.add(event);
        stream.receiveMonitorEvents(monitor, handler);
        return delivered;
    }

    private static void sendOk(ZLinkJavaStreamSocket stream, ZLinkStreamHeader header, int channel,
            int generation, Message payload) throws Exception {
        stream.sendUnreliableAsync(PEER, header, List.of(payload), channel, generation)
                .toCompletableFuture().get(5, TimeUnit.SECONDS);
    }

    @Test
    void byteStreamRouteSendsAKindSixHeaderToCore() throws Exception {
        for (String scheme : List.of("tcp", "tls", "ws", "wss", "ipc", "inproc")) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream = new ZLinkJavaStreamSocket(
                            context.createStreamSocket(), new ZLinkStateLane(), admission);
                    var payload = Message.from("payload")) {
                ready(stream, PEER, scheme + "://127.0.0.1:1");
                assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(PEER), scheme);
                sendOk(stream, send("Push"), 200, 0, payload);

                assertEquals(0, admission.reliable.get(), scheme);
                assertEquals(1, admission.unreliable.size(), scheme);
                var submit = admission.unreliable.getFirst();
                assertEquals(200, submit.channel());
                assertEquals(0, submit.generation());
                assertEquals(6, submit.header()[1], scheme + ": wire kind");
                ZLinkStreamHeader decoded = ZLinkStreamHeaderCodec.decodeOrPlain(submit.header());
                assertEquals(new ZLinkStreamHeader.Unreliable(200, 0), decoded.unreliable().orElseThrow());
                assertArrayEquals(payload.toByteArray(), submit.body());
            }
        }
    }

    @Test
    void datagramRouteKeepsTheSendHeaderAndTheCorePrefix() throws Exception {
        for (String scheme : List.of("udp", "quic")) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream = new ZLinkJavaStreamSocket(
                            context.createStreamSocket(), new ZLinkStateLane(), admission);
                    var payload = Message.from("payload")) {
                ready(stream, PEER, scheme + "://127.0.0.1:1");
                assertEquals(Optional.of(ZLinkStreamRoute.DATAGRAM), stream.route(PEER));
                sendOk(stream, send("Push").withActorSlot(7), 5, 1, payload);

                var submit = admission.unreliable.getFirst();
                assertEquals(5, submit.channel());
                assertEquals(1, submit.generation());
                assertEquals(1, submit.header()[1], scheme + ": wire kind stays Send");
                assertTrue(ZLinkStreamHeaderCodec.decodeOrPlain(submit.header()).unreliable().isEmpty());
            }
        }
    }

    @Test
    void sendBeforeCoreReportedTheConnectionIsABug() throws Exception {
        var admission = new Admission();
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(
                        context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            var failed = stream.sendUnreliableAsync(PEER, send("Push"), List.of(payload), 1, 0);
            var failure = assertThrows(ExecutionException.class,
                    () -> failed.toCompletableFuture().get(5, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(admission.unreliable.isEmpty());
            assertEquals(0, admission.reliable.get());
        }
    }

    @Test
    void coreRefusalFailsTheSendWithoutALowerToReliable() throws Exception {
        var admission = new Admission();
        admission.accept = false;
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(
                        context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            ready(stream, PEER, "inproc://stream");
            var failed = stream.sendUnreliableAsync(PEER, send("Push"), List.of(payload), 1, 0);
            var failure = assertThrows(ExecutionException.class,
                    () -> failed.toCompletableFuture().get(5, TimeUnit.SECONDS));
            var submit = assertInstanceOf(ZlinkSubmitException.class, failure.getCause());
            assertEquals(SubmitResult.NOT_SUPPORTED, submit.getResult());
            assertEquals(0, admission.reliable.get(), "no reliable fallback");
        }
    }

    @Test
    void unknownSchemeAndChangedTransportLeaveNoRoute() throws Exception {
        var admission = new Admission();
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(
                        context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            var other = RoutingId.from("other");
            // The session is still handed to the handler so the failure can close it.
            assertEquals(List.of(MonitorEventType.CONNECTION_READY), ready(stream, other, "foo://x"));
            assertTrue(stream.route(other).isEmpty());
            ready(stream, PEER, "tcp://127.0.0.1:1");
            ready(stream, PEER, "udp://127.0.0.1:1");
            assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(PEER),
                    "a later report with another transport does not replace the route");
            var failed = stream.sendUnreliableAsync(other, send("Push"), List.of(payload), 1, 0);
            assertThrows(ExecutionException.class,
                    () -> failed.toCompletableFuture().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void awaitRouteBlocksUntilConnectionReadyAndFailsOnUnknownTransportOrTimeout() throws Exception {
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(
                        context.createStreamSocket(), new ZLinkStateLane(), new Admission())) {
            var late = new Thread(() -> {
                try {
                    Thread.sleep(300);
                } catch (InterruptedException ignored) {
                }
                ready(stream, PEER, "tcp://127.0.0.1:1");
            });
            long start = System.nanoTime();
            late.start();
            stream.awaitRoute(PEER, Duration.ofSeconds(5));
            assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(250),
                    "awaitRoute returned before ConnectionReady");
            assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(PEER));
            late.join();

            var unknown = RoutingId.from("unknown");
            ready(stream, unknown, "foo://x");
            assertThrows(IllegalStateException.class,
                    () -> stream.awaitRoute(unknown, Duration.ofSeconds(5)));
            assertThrows(IllegalStateException.class,
                    () -> stream.awaitRoute(RoutingId.from("never"), Duration.ofMillis(100)));
        }
    }

    @Test
    void boundActorFrameTakesTheSessionsRouteInOneEncode() throws Exception {
        for (boolean byteStream : List.of(true, false)) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream = new ZLinkJavaStreamSocket(
                            context.createStreamSocket(), new ZLinkStateLane(), admission);
                    var payload = Message.from("payload")) {
                ready(stream, PEER, (byteStream ? "tls" : "udp") + "://127.0.0.1:1");
                Message frame = Message.from(
                        ZLinkStreamFrameCodec.encode(send("Push"), payload.toByteArray()));
                try {
                    stream.sendBoundSessionPushAsync(PEER, 9, List.of(frame), 4, 2)
                            .toCompletableFuture().get(5, TimeUnit.SECONDS);
                } finally {
                    frame.close();
                }
                var submit = admission.unreliable.getFirst();
                assertEquals(4, submit.channel());
                assertEquals(2, submit.generation());
                var decoded = ZLinkStreamHeaderCodec.decodeOrPlain(submit.header());
                assertEquals(9, decoded.actorSlot().orElseThrow());
                assertEquals(byteStream, decoded.unreliable().isPresent());
                assertEquals(byteStream ? 6 : 1, submit.header()[1]);
                assertEquals(0, admission.reliable.get());
            }
        }
    }
}
