package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.concurrent.CompletionException;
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
                StreamSocket socket,
                RoutingId rid,
                int channel,
                int generation,
                int headerLength,
                ByteBuffer body) {
            byte[] bytes = new byte[body.remaining()];
            body.duplicate().get(bytes);
            unreliable.add(
                    new CoreSubmit(
                            channel,
                            generation,
                            java.util.Arrays.copyOf(bytes, headerLength),
                            java.util.Arrays.copyOfRange(bytes, headerLength, bytes.length)));
            return accept;
        }
    }

    private static ZLinkStreamHeader send(String name) {
        return new ZLinkStreamHeader(
                ZLinkStreamMessageKind.SEND,
                ZLinkStreamCodec.RAW,
                null,
                Optional.empty(),
                name,
                Map.of());
    }

    /** Delivers one ConnectionReady event the way Core's monitor reports it. */
    static List<MonitorEventType> ready(
            ZLinkJavaStreamSocket stream, RoutingId rid, String localEndpoint) {
        var events = new ArrayDeque<ZLinkBackendSocketMonitorEvent>();
        events.add(
                new ZLinkBackendSocketMonitorEvent(
                        MonitorEventType.CONNECTION_READY.name(),
                        Optional.of(rid),
                        localEndpoint,
                        "",
                        MonitorEventFlags.CONNECTION_READY_EDGE.mask()));
        var delivered = new ArrayList<MonitorEventType>();
        var monitorType = ZLinkBackendSocketMonitor.class;
        var monitor =
                (ZLinkBackendSocketMonitor)
                        Proxy.newProxyInstance(
                                monitorType.getClassLoader(),
                                new Class<?>[] {monitorType},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "isClosed" -> events.isEmpty();
                                            case "waitForReadable" -> true;
                                            case "recvDontWait" -> events.remove();
                                            default -> throw new AssertionError(method.getName());
                                        });
        ZLinkBackendStreamErrorHandler handler =
                (peer, event, code, message) -> delivered.add(event);
        stream.receiveMonitorEvents(monitor, handler).toCompletableFuture().join();
        return delivered;
    }

    private static void sendOk(
            ZLinkJavaStreamSocket stream,
            ZLinkStreamHeader header,
            int channel,
            int generation,
            Message payload)
            throws Exception {
        stream.sendUnreliableAsync(PEER, header, List.of(payload), channel, generation)
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
    }

    @Test
    void byteStreamRouteSendsAKindSixHeaderToCore() throws Exception {
        for (String scheme : List.of("tcp", "tls", "ws", "wss", "ipc", "inproc")) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream =
                            new ZLinkJavaStreamSocket(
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
                assertEquals(
                        new ZLinkStreamHeader.Unreliable(200, 0),
                        decoded.unreliable().orElseThrow());
                assertArrayEquals(payload.toByteArray(), submit.body());
            }
        }
    }

    @Test
    void datagramRouteKeepsTheSendHeaderAndTheCorePrefix() throws Exception {
        for (String scheme : List.of("udp", "quic")) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream =
                            new ZLinkJavaStreamSocket(
                                    context.createStreamSocket(), new ZLinkStateLane(), admission);
                    var payload = Message.from("payload")) {
                ready(stream, PEER, scheme + "://127.0.0.1:1");
                assertEquals(Optional.of(ZLinkStreamRoute.DATAGRAM), stream.route(PEER));
                sendOk(stream, send("Push").withActorSlot(7), 5, 1, payload);

                var submit = admission.unreliable.getFirst();
                assertEquals(5, submit.channel());
                assertEquals(1, submit.generation());
                assertEquals(1, submit.header()[1], scheme + ": wire kind stays Send");
                assertTrue(
                        ZLinkStreamHeaderCodec.decodeOrPlain(submit.header())
                                .unreliable()
                                .isEmpty());
            }
        }
    }

    @Test
    void sendBeforeCoreReportedTheConnectionIsABug() throws Exception {
        var admission = new Admission();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            var failed = stream.sendUnreliableAsync(PEER, send("Push"), List.of(payload), 1, 0);
            var failure =
                    assertThrows(
                            ExecutionException.class,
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
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            // The admission stub injects a generic Core refusal on this route.
            ready(stream, PEER, "tcp://127.0.0.1:1");
            var failed = stream.sendUnreliableAsync(PEER, send("Push"), List.of(payload), 1, 0);
            var failure =
                    assertThrows(
                            ExecutionException.class,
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
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(), new ZLinkStateLane(), admission);
                var payload = Message.from("payload")) {
            var other = RoutingId.from("other");
            // The session is still handed to the handler so the failure can close it.
            assertEquals(
                    List.of(MonitorEventType.CONNECTION_READY), ready(stream, other, "foo://x"));
            assertTrue(stream.route(other).isEmpty());
            ready(stream, PEER, "tcp://127.0.0.1:1");
            ready(stream, PEER, "udp://127.0.0.1:1");
            assertEquals(
                    Optional.of(ZLinkStreamRoute.BYTE_STREAM),
                    stream.route(PEER),
                    "a later report with another transport does not replace the route");
            var failed = stream.sendUnreliableAsync(other, send("Push"), List.of(payload), 1, 0);
            assertThrows(
                    ExecutionException.class,
                    () -> failed.toCompletableFuture().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void routeReadyCompletesAtConnectionReadyAndFailsOnUnknownTransportOrEndsOnClose()
            throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var wait = stream.routeReady(PEER, new CompletableFuture<>()).toCompletableFuture();
            assertTrue(!wait.isDone(), "completed before ConnectionReady");
            ready(stream, PEER, "tcp://127.0.0.1:1");
            wait.get(5, TimeUnit.SECONDS);
            assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(PEER));

            var unknown = RoutingId.from("unknown");
            var unknownWait =
                    stream.routeReady(unknown, new CompletableFuture<>()).toCompletableFuture();
            ready(stream, unknown, "foo://x");
            assertThrows(ExecutionException.class, () -> unknownWait.get(5, TimeUnit.SECONDS));
            var closing = new CompletableFuture<Void>();
            var never = stream.routeReady(RoutingId.from("never"), closing).toCompletableFuture();
            assertTrue(!never.isDone());
            closing.complete(null);
            never.get(5, TimeUnit.SECONDS);
        }
    }

    static ZLinkBackendSocketMonitor monitorOf(List<ZLinkBackendSocketMonitorEvent> list) {
        var events = new ArrayDeque<>(list);
        var monitorType = ZLinkBackendSocketMonitor.class;
        return (ZLinkBackendSocketMonitor)
                Proxy.newProxyInstance(
                        monitorType.getClassLoader(),
                        new Class<?>[] {monitorType},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "isClosed" -> events.isEmpty();
                                    case "waitForReadable" -> true;
                                    case "recvDontWait" -> events.remove();
                                    default -> throw new AssertionError(method.getName());
                                });
    }

    static ZLinkBackendSocketMonitorEvent event(MonitorEventType type, RoutingId rid) {
        return new ZLinkBackendSocketMonitorEvent(
                type.name(),
                Optional.of(rid),
                "tcp://127.0.0.1:1",
                "",
                type == MonitorEventType.CONNECTION_READY
                        ? MonitorEventFlags.CONNECTION_READY_EDGE.mask()
                        : 0);
    }

    @Test
    void streamMonitorRecovery() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var attempts = new ArrayList<Long>();
            var delivered = new CompletableFuture<MonitorEventType>();
            var monitorType = ZLinkBackendSocketMonitor.class;
            var monitor =
                    (ZLinkBackendSocketMonitor)
                            Proxy.newProxyInstance(
                                    monitorType.getClassLoader(),
                                    new Class<?>[] {monitorType},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "isClosed" -> attempts.size() == 3;
                                                case "waitForReadable" -> true;
                                                case "recvDontWait" -> {
                                                    attempts.add(System.nanoTime());
                                                    if (attempts.size() < 3)
                                                        throw new IllegalStateException(
                                                                "monitor read");
                                                    yield event(
                                                            MonitorEventType.CONNECTION_READY,
                                                            PEER);
                                                }
                                                default ->
                                                        throw new AssertionError(method.getName());
                                            });
            stream.receiveMonitorEvents(
                            monitor, (rid, type, code, message) -> delivered.complete(type))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(3, attempts.size());
            assertEquals(MonitorEventType.CONNECTION_READY, delivered.getNow(null));
            for (int index = 1; index < attempts.size(); index++)
                assertTrue(
                        attempts.get(index) - attempts.get(index - 1)
                                >= TimeUnit.MILLISECONDS.toNanos(100));
        }
    }

    @Test
    void streamMonitorAdmission() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var polling = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var handled = new CompletableFuture<Void>();
            var reads = new java.util.concurrent.atomic.AtomicInteger();
            var monitorType = ZLinkBackendSocketMonitor.class;
            var monitor =
                    (ZLinkBackendSocketMonitor)
                            Proxy.newProxyInstance(
                                    monitorType.getClassLoader(),
                                    new Class<?>[] {monitorType},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "isClosed" -> release.isDone();
                                                case "waitForReadable" -> {
                                                    polling.complete(null);
                                                    release.join();
                                                    yield false;
                                                }
                                                case "recvDontWait" -> {
                                                    assertEquals(1, reads.incrementAndGet());
                                                    yield event(
                                                            MonitorEventType.CONNECTION_READY,
                                                            PEER);
                                                }
                                                default ->
                                                        throw new AssertionError(method.getName());
                                            });
            var reader =
                    Thread.startVirtualThread(
                            () ->
                                    stream.receiveMonitorEvents(
                                            monitor,
                                            (rid, type, code, message) -> handled.complete(null)));
            try {
                polling.get(5, TimeUnit.SECONDS);
                stream.drainMonitor(PEER, () -> !handled.isDone())
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                assertTrue(handled.isDone());
                assertEquals(1, reads.get());
            } finally {
                release.complete(null);
                reader.join(5000);
            }
        }
    }

    @Test
    void aBlockedReadyHandlerDoesNotDelayAnotherPeerThroughAMonitorBurst() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var other = RoutingId.from("last-peer");
            var entered = new CompletableFuture<Void>();
            var release = new CompletableFuture<Void>();
            var delivered = new CompletableFuture<Void>();
            var events = new ArrayList<ZLinkBackendSocketMonitorEvent>();
            events.add(event(MonitorEventType.CONNECTION_READY, PEER));
            // Exceed the former socket-wide callback queue while the first peer is blocked.
            for (int index = 0; index < 1100; index++) {
                events.add(
                        event(MonitorEventType.CONNECTION_READY, RoutingId.from("peer-" + index)));
            }
            events.add(event(MonitorEventType.CONNECTION_READY, other));
            var reader =
                    Thread.ofPlatform()
                            .daemon()
                            .start(
                                    () ->
                                            stream.receiveMonitorEvents(
                                                    monitorOf(events),
                                                    (rid, type, code, message) -> {
                                                        if (rid.equals(PEER)) {
                                                            entered.complete(null);
                                                            release.join();
                                                        } else if (rid.equals(other)) {
                                                            delivered.complete(null);
                                                        }
                                                    }));
            try {
                entered.get(5, TimeUnit.SECONDS);
                delivered.get(5, TimeUnit.SECONDS);
                assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(other));
            } finally {
                release.complete(null);
                reader.join(5000);
            }
        }
    }

    @Test
    void aHigherReadyRidDoesNotRejectAnEarlierPendingRoute() throws Exception {
        var earlier = RoutingId.from(5L);
        var later = RoutingId.from(6L);
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            ready(stream, later, "wss://127.0.0.1:1");
            var pending =
                    stream.routeReady(earlier, new CompletableFuture<>()).toCompletableFuture();
            assertFalse(pending.isDone(), "RID 5 must wait for its own Ready report");
            ready(stream, earlier, "tls://127.0.0.1:1");
            assertTrue(pending.get(5, TimeUnit.SECONDS));
            assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(earlier));
        }
    }

    @Test
    void aLateRouteWaitDoesNotReopenADisconnectedPeer() {
        var disconnected = RoutingId.from(0xffff_ffffL);
        var next = RoutingId.from(1L);
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            stream.receiveMonitorEvents(
                            monitorOf(List.of(event(MonitorEventType.DISCONNECTED, disconnected))),
                            (rid, type, code, message) -> {})
                    .toCompletableFuture()
                    .join();
            var closing = new CompletableFuture<Void>();
            var late = stream.routeReady(disconnected, closing).toCompletableFuture();
            assertTrue(late.isCompletedExceptionally(), "a late wait must fail immediately");
            assertInstanceOf(
                    IllegalStateException.class,
                    assertThrows(java.util.concurrent.CompletionException.class, late::join)
                            .getCause());
            assertFalse(closing.isDone());
            assertTrue(stream.route(disconnected).isEmpty());
            var nextWait = stream.routeReady(next, closing).toCompletableFuture();
            assertFalse(nextWait.isDone(), "the next canonical RID is still awaiting Ready");
            ready(stream, next, "tcp://127.0.0.1:1");
            assertTrue(nextWait.join());
            assertTrue(
                    stream.routeReady(disconnected, closing)
                            .toCompletableFuture()
                            .isCompletedExceptionally());
        }
    }

    @Test
    void disconnectCleanupFollowsTheEarlierReadyHandlerOfTheSameConnection() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var entered = new java.util.concurrent.CountDownLatch(1);
            var release = new java.util.concurrent.CountDownLatch(1);
            var order = new java.util.concurrent.CopyOnWriteArrayList<MonitorEventType>();
            ZLinkBackendStreamErrorHandler handler =
                    (peer, type, code, message) -> {
                        if (type == MonitorEventType.CONNECTION_READY) {
                            entered.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException interrupted) {
                                throw new IllegalStateException(interrupted);
                            }
                        }
                        order.add(type);
                    };
            var monitor =
                    monitorOf(
                            List.of(
                                    event(MonitorEventType.CONNECTION_READY, PEER),
                                    event(MonitorEventType.DISCONNECTED, PEER)));
            var drained = stream.receiveMonitorEvents(monitor, handler).toCompletableFuture();
            try {
                assertTrue(entered.await(5, TimeUnit.SECONDS));
                assertTrue(!drained.isDone());
                assertEquals(
                        Optional.of(ZLinkStreamRoute.BYTE_STREAM),
                        stream.route(PEER),
                        "the route was dropped before the earlier READY handler finished");
            } finally {
                release.countDown();
            }
            drained.get(5, TimeUnit.SECONDS);
            assertEquals(
                    List.of(MonitorEventType.CONNECTION_READY, MonitorEventType.DISCONNECTED),
                    order);
            assertTrue(stream.route(PEER).isEmpty(), "the route outlived its connection");
        }
    }

    @Test
    void anErrorFromOneHandlerDoesNotStopLaterEvents() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var order = new java.util.concurrent.CopyOnWriteArrayList<MonitorEventType>();
            var other = RoutingId.from("other");
            ZLinkBackendStreamErrorHandler handler =
                    (peer, type, code, message) -> {
                        order.add(type);
                        if (peer.equals(PEER)) {
                            throw new AssertionError("handler failed with an Error");
                        }
                    };
            stream.receiveMonitorEvents(
                            monitorOf(
                                    List.of(
                                            event(MonitorEventType.CONNECTION_READY, PEER),
                                            event(MonitorEventType.CONNECTION_READY, other))),
                            handler)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(
                    List.of(MonitorEventType.CONNECTION_READY, MonitorEventType.CONNECTION_READY),
                    order);
            assertEquals(Optional.of(ZLinkStreamRoute.BYTE_STREAM), stream.route(other));
        }
    }

    @Test
    void anInterruptedReaderCanObserveItsLastCallbackCompletion() throws Exception {
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                new Admission())) {
            var stillInterrupted = new java.util.concurrent.atomic.AtomicBoolean();
            var deliverer = new java.util.concurrent.atomic.AtomicReference<Thread>();
            var readerRef = new java.util.concurrent.atomic.AtomicReference<Thread>();
            var reader =
                    new Thread(
                            () -> {
                                stream.receiveMonitorEvents(
                                                monitorOf(
                                                        List.of(
                                                                event(
                                                                        MonitorEventType
                                                                                .CONNECTION_READY,
                                                                        PEER))),
                                                (peer, type, code, message) -> {
                                                    deliverer.set(Thread.currentThread());
                                                    readerRef.get().interrupt();
                                                })
                                        .toCompletableFuture()
                                        .join();
                                stillInterrupted.set(Thread.currentThread().isInterrupted());
                            });
            readerRef.set(reader);
            reader.start();
            reader.join(5000);
            assertTrue(!reader.isAlive(), "the reader did not return");
            assertTrue(stillInterrupted.get(), "the interrupt flag was lost");
            var handlerThread = deliverer.get();
            assertTrue(handlerThread != null, "the monitor event was not delivered");
            handlerThread.join(5000);
            assertTrue(
                    !handlerThread.isAlive(),
                    "the handler thread outlived its reader: "
                            + java.util.Arrays.toString(handlerThread.getStackTrace()));
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {true, false})
    void boundActorPushWithoutStreamRouteRejectsBeforeCoreAdmission(boolean preEncoded) {
        var admission = new Admission();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(), new ZLinkStateLane(), admission);
                var frame =
                        Message.from(ZLinkStreamFrameCodec.encode(send("Push"), new byte[] {1}))) {
            var stage =
                    preEncoded
                            ? stream.sendBoundSessionPushAsync(PEER, 9, List.of(frame), 4, 2)
                            : stream.sendUnreliableAsync(
                                    PEER, send("Push").withActorSlot(9), List.of(frame), 4, 2);
            var submission = stage.toCompletableFuture();
            assertTrue(submission.isCompletedExceptionally());
            var failure = assertThrows(CompletionException.class, submission::join);
            assertEquals(
                    SubmitResult.NOT_CONNECTED,
                    assertInstanceOf(ZlinkSubmitException.class, failure.getCause()).getResult());
            assertEquals(0, admission.unreliable.size());
            assertEquals(0, admission.reliable.get());
        }
    }

    @Test
    void boundActorFrameTakesTheSessionsRouteInOneEncode() throws Exception {
        for (boolean byteStream : List.of(true, false)) {
            var admission = new Admission();
            try (var context = Zlink.createContext();
                    var stream =
                            new ZLinkJavaStreamSocket(
                                    context.createStreamSocket(), new ZLinkStateLane(), admission);
                    var payload = Message.from("payload")) {
                ready(stream, PEER, (byteStream ? "tls" : "udp") + "://127.0.0.1:1");
                Message frame =
                        Message.from(
                                ZLinkStreamFrameCodec.encode(send("Push"), payload.toByteArray()));
                try {
                    stream.sendBoundSessionPushAsync(PEER, 9, List.of(frame), 4, 2)
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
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
