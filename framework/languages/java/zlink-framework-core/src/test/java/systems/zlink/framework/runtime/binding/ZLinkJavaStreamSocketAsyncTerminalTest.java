package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assumptions.assumeTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.io.TempDir;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ConfigResult;
import systems.zlink.contracts.errors.ZlinkConfigException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.StreamSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.streams.ZLinkStreamActorControl;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderFlag;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamMessageKind;
import systems.zlink.runtime.framework.FrameworkStreamOperations;

import java.io.File;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.net.Socket;
import java.net.URI;
import java.nio.ByteBuffer;
import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.Arrays;
import java.util.EnumSet;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BiConsumer;

final class ZLinkJavaStreamSocketAsyncTerminalTest {
    @Test
    void sendAfterSocketCloseIsAnImmediateInvalidOperation() {
        var rid = RoutingId.from("closed-peer");
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null);
                var payload = Message.from("payload")) {
            stream.close();

            assertThrows(
                    IllegalStateException.class,
                    () ->
                            stream.sendAsync(
                                    rid,
                                    streamHeader(ZLinkStreamMessageKind.SEND, "push"),
                                    List.of(payload)));
        }
    }

    @Test
    void command54AfterSocketCloseIsAnImmediateInvalidOperation() {
        var rid = RoutingId.from("closed-peer");
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            stream.close();

            // 07-framework-error-model §3: a closed handle is the language invalid-operation
            // error at the call site, never a remote error reply.
            assertThrows(
                    IllegalStateException.class,
                    () -> stream.disconnectBoundSessionPeerAsync(rid, 1));
        }
    }

    @Test
    void queuedPermitTerminationProjectsToShuttingDown() {
        var failure =
                ZLinkJavaRawMeshNode.requestFailure(
                        new ZlinkSubmitException(SubmitResult.TERMINATED));

        assertEquals(
                systems.zlink.framework.errors.ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                ((systems.zlink.framework.errors.ZLinkFrameworkException) failure).kind());
    }

    @Test
    void unreliableBoundPushWithoutCoreRouteIsUnavailable() {
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null);
                var frame =
                        Message.from(
                                ZLinkStreamFrameCodec.encode(
                                        ZLinkStreamMessageKind.SEND,
                                        ZLinkStreamCodec.RAW,
                                        Optional.empty(),
                                        "Push",
                                        new byte[] {1}))) {
            var rid = RoutingId.from("missing-peer");
            var terminal =
                    systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls
                            .adaptBoundSession(
                                    stream.sendBoundSessionPushAsync(rid, 1, List.of(frame), 7, 1),
                                    7);
            var failure =
                    assertThrows(
                            java.util.concurrent.CompletionException.class,
                            terminal.toCompletableFuture()::join);
            assertEquals(
                    systems.zlink.framework.errors.ZLinkFrameworkErrorKind.UNAVAILABLE,
                    ((systems.zlink.framework.errors.ZLinkFrameworkException) failure.getCause())
                            .kind());
        }
    }

    @Test
    void unreliableOnAByteStreamRouteNeverLowersToReliable() throws Exception {
        var unreliableSubmissions = new AtomicInteger();
        var reliableSubmissions = new AtomicInteger();
        var result = new AtomicReference<SubmitResult>(SubmitResult.NOT_SUPPORTED);
        var routingId = RoutingId.from("peer");
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var payload = Message.from("payload")) {
            var socket =
                    udpSocket(
                            nativeSocket,
                            () -> {
                                throw new AssertionError("Unexpected receive");
                            });
            var admission =
                    new FrameworkStreamOperations.Access() {
                        @Override
                        public CompletionStage<Void> send(
                                StreamSocket unused,
                                RoutingId rid,
                                List<Message> parts,
                                Duration timeout) {
                            reliableSubmissions.incrementAndGet();
                            var frame =
                                    ZLinkStreamFrameCodec.tryDecode(parts.getFirst().toByteArray())
                                            .orElseThrow();
                            assertEquals(
                                    7,
                                    ZLinkStreamHeaderCodec.decodeOrPlain(frame.header())
                                            .actorSlot()
                                            .orElseThrow());
                            assertArrayEquals(payload.toByteArray(), frame.body());
                            return CompletableFuture.completedFuture(null);
                        }

                        @Override
                        public boolean sendUnreliable(
                                StreamSocket unused,
                                RoutingId rid,
                                int channel,
                                int generation,
                                int headerLength,
                                ByteBuffer body) {
                            unreliableSubmissions.incrementAndGet();
                            assertEquals(routingId, rid);
                            assertEquals(255, channel);
                            assertEquals(1, generation);
                            assertTrue(body.isDirect());
                            byte[] header = new byte[headerLength];
                            body.get(header);
                            assertEquals(
                                    7,
                                    ZLinkStreamHeaderCodec.decodeOrPlain(header)
                                            .actorSlot()
                                            .orElseThrow());
                            assertEquals(payload.dataBuffer(), body);
                            if (result.get() == SubmitResult.NOT_SUPPORTED) return false;
                            if (result.get() == SubmitResult.OK) return true;
                            throw new ZlinkSubmitException(result.get());
                        }
                    };
            try (var stream = new ZLinkJavaStreamSocket(socket, new ZLinkStateLane(), admission)) {
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(
                        stream, routingId, "tcp://127.0.0.1:1");
                var header =
                        new ZLinkStreamHeader(
                                        ZLinkStreamMessageKind.SEND,
                                        ZLinkStreamCodec.RAW,
                                        null,
                                        Optional.empty(),
                                        "Push",
                                        Map.of())
                                .withActorSlot(7);
                var refused =
                        stream.sendUnreliableAsync(routingId, header, List.of(payload), 255, 1);
                var refusal =
                        assertThrows(
                                ExecutionException.class,
                                () -> refused.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(
                        SubmitResult.NOT_SUPPORTED,
                        ((ZlinkSubmitException) refusal.getCause()).getResult());
                assertEquals(0, reliableSubmissions.get());
                result.set(SubmitResult.OK);
                stream.sendUnreliableAsync(routingId, header, List.of(payload), 255, 1)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);
                result.set(SubmitResult.NOT_CONNECTED);
                var failed =
                        stream.sendUnreliableAsync(routingId, header, List.of(payload), 255, 1);
                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () -> failed.toCompletableFuture().get(5, TimeUnit.SECONDS));
                assertEquals(
                        SubmitResult.NOT_CONNECTED,
                        ((ZlinkSubmitException) failure.getCause()).getResult());
                assertEquals(3, unreliableSubmissions.get());
                assertEquals(0, reliableSubmissions.get());
            }
        }
    }

    @Test
    void actorBindDoesNotScanOtherSessionsAsRegistryGrows() throws Exception {
        int atHundred = scanEntriesForBind(100);
        int atEightThousand = scanEntriesForBind(8_000);
        System.out.printf(
                "Bind registry scope: 100 sessions -> %d, 8000 sessions -> %d%n",
                atHundred, atEightThousand);
        assertEquals(atHundred, atEightThousand, "socket-wide registry entries scanned per bind");
        assertEquals(0, atEightThousand, "bind must look up its Session directly");
    }

    @Test
    void peerDisconnectRetiresOnlyItsSessionAndEvictsTheEmptyEntry() throws Exception {
        var peerReady = new CompletableFuture<RoutingId>();
        var other = RoutingId.from("other");
        var registry = new ScanCountingRegistry();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                (socket, route, parts, timeout) ->
                                        CompletableFuture.completedFuture(null),
                                registry)) {
            stream.onTransportError(
                    (rid, event, code, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) {
                            peerReady.complete(rid);
                        }
                    });
            stream.bind("tcp://127.0.0.1:0");
            var endpoint = URI.create(stream.lastEndpoint());
            try (var client = new Socket(endpoint.getHost(), endpoint.getPort())) {
                var peer = peerReady.get(5, TimeUnit.SECONDS);
                admitTestBinding(stream, peer, 1);
                admitTestBinding(stream, peer, 2);
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, other, "tcp://127.0.0.1:1");
                admitTestBinding(stream, other, 1);
                assertEquals(Set.of(peer, other), registry.keySet());
                registry.scannedEntries = 0;

                stream.disconnectPeer(peer);

                assertEquals(0, registry.scannedEntries);
                assertEquals(Set.of(other), registry.keySet());
            }
        }
        assertTrue(registry.isEmpty(), "socket close removes the remaining Session");
    }

    private static int scanEntriesForBind(int bindings) throws Exception {
        var registry = new ScanCountingRegistry();
        var target = RoutingId.from("target");
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                (socket, route, parts, timeout) ->
                                        CompletableFuture.completedFuture(null),
                                registry)) {

            ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, target, "tcp://127.0.0.1:1");
            admitTestBinding(stream, target, 1);
            for (int peer = 1; peer < bindings; peer++) {
                var rid = RoutingId.from(peer);
                ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, rid, "tcp://127.0.0.1:1");
                admitTestBinding(stream, rid, 1);
            }
            assertEquals(bindings, registry.size());
            registry.scannedEntries = 0;
            admitTestBinding(stream, target, 2);
            return registry.scannedEntries;
        }
    }

    private static void admitTestBinding(ZLinkJavaStreamSocket stream, RoutingId rid, int slot)
            throws Exception {
        try (var bound = Message.from(ZLinkStreamActorControl.bound(slot, "actor"));
                var generation = Message.from(ZLinkStreamActorControl.generation(slot, 1))) {
            stream.admitActorBound(
                            rid,
                            streamHeader(
                                    ZLinkStreamMessageKind.CONTROL, ZLinkStreamActorControl.BOUND),
                            bound,
                            streamHeader(
                                    ZLinkStreamMessageKind.CONTROL,
                                    ZLinkStreamActorControl.GENERATION),
                            generation)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }
    }

    private static final class ScanCountingRegistry
            extends ConcurrentHashMap<RoutingId, RidEgress.Queue> {
        private int scannedEntries;

        @Override
        public Set<Map.Entry<RoutingId, RidEgress.Queue>> entrySet() {
            scannedEntries += size();
            return super.entrySet();
        }

        @Override
        public void forEach(BiConsumer<? super RoutingId, ? super RidEgress.Queue> action) {
            scannedEntries += size();
            super.forEach(action);
        }
    }

    @Test
    void udpBoundControlsAreAdmittedBeforeSameSessionReplyAndSend() throws Exception {
        var admissions = new java.util.concurrent.CopyOnWriteArrayList<String>();
        var boundAdmission = new CompletableFuture<Void>();
        var rid = RoutingId.from("peer");
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                (socket, route, parts, timeout) -> {
                                    var frame =
                                            ZLinkStreamFrameCodec.tryDecode(
                                                            parts.getFirst().toByteArray())
                                                    .orElseThrow();
                                    var header =
                                            ZLinkStreamHeaderCodec.decodeOrPlain(frame.header());
                                    admissions.add(
                                            header.kind() == ZLinkStreamMessageKind.RESPONSE
                                                    ? "reply"
                                                    : header.name());
                                    return header.name().equals(ZLinkStreamActorControl.BOUND)
                                            ? boundAdmission
                                            : CompletableFuture.completedFuture(null);
                                });
                var bound = Message.from(ZLinkStreamActorControl.bound(1, "actor"));
                var generation = Message.from(ZLinkStreamActorControl.generation(1, 1));
                var body = Message.from("payload")) {
            var boundControls =
                    stream.admitActorBound(
                            rid,
                            streamHeader(
                                    ZLinkStreamMessageKind.CONTROL, ZLinkStreamActorControl.BOUND),
                            bound,
                            streamHeader(
                                    ZLinkStreamMessageKind.CONTROL,
                                    ZLinkStreamActorControl.GENERATION),
                            generation);
            try {
                assertEquals(List.of(ZLinkStreamActorControl.BOUND), admissions);
                var reply =
                        stream.replyAsync(
                                rid,
                                streamHeader(ZLinkStreamMessageKind.RESPONSE, "reply"),
                                List.of(body));
                var send =
                        stream.sendAsync(
                                rid,
                                streamHeader(ZLinkStreamMessageKind.SEND, "send"),
                                List.of(body));
                boundAdmission.complete(null);
                CompletableFuture.allOf(
                                boundControls.toCompletableFuture(),
                                reply.toCompletableFuture(),
                                send.toCompletableFuture())
                        .get(5, TimeUnit.SECONDS);
                assertEquals(
                        List.of(
                                ZLinkStreamActorControl.BOUND,
                                ZLinkStreamActorControl.GENERATION,
                                "reply",
                                "send"),
                        admissions);
            } finally {
                boundAdmission.complete(null);
            }
        }
    }

    @Test
    void udpUnreliableAdmissionDoesNotWaitForReliableBindingLane() throws Exception {
        var reliableAdmission = new CompletableFuture<Void>();
        var reliableStarted = new CountDownLatch(1);
        var udpAdmissions = new AtomicInteger();
        var rid = RoutingId.from("peer");
        try (var context = Zlink.createContext();
                var nativeSocket = context.createStreamSocket();
                var stream =
                        new ZLinkJavaStreamSocket(
                                udpSocket(
                                        nativeSocket,
                                        () -> {
                                            throw new AssertionError("Unexpected receive");
                                        }),
                                new ZLinkStateLane(),
                                new FrameworkStreamOperations.Access() {
                                    @Override
                                    public CompletionStage<Void> send(
                                            StreamSocket socket,
                                            RoutingId route,
                                            List<Message> parts,
                                            Duration timeout) {
                                        reliableStarted.countDown();
                                        return reliableAdmission;
                                    }

                                    @Override
                                    public boolean sendUnreliable(
                                            StreamSocket socket,
                                            RoutingId route,
                                            int channel,
                                            int generation,
                                            int headerLength,
                                            ByteBuffer body) {
                                        udpAdmissions.incrementAndGet();
                                        return true;
                                    }
                                });
                var payload = Message.from("payload")) {
            ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, rid, "udp://127.0.0.1:1");
            var header = streamHeader(ZLinkStreamMessageKind.SEND, "push").withActorSlot(7);
            var reliable = stream.sendAsync(rid, header, List.of(payload));
            try {
                assertTrue(reliableStarted.await(5, TimeUnit.SECONDS));
                for (int i = 0; i < 2; i++) {
                    stream.sendUnreliableAsync(rid, header, List.of(payload), 200, 1)
                            .toCompletableFuture()
                            .get(2, TimeUnit.SECONDS);
                }
                assertEquals(2, udpAdmissions.get());
            } finally {
                reliableAdmission.complete(null);
                reliable.toCompletableFuture().get(5, TimeUnit.SECONDS);
            }
        }
    }

    @org.junit.jupiter.params.ParameterizedTest
    @org.junit.jupiter.params.provider.ValueSource(booleans = {false, true})
    void unreliableBoundPushUsesTheSlottedFrameOnADatagramRoute(boolean udpAccepted)
            throws Exception {
        var rid = RoutingId.from("peer");
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        null,
                        Optional.empty(),
                        "push",
                        Map.of("test", "preserved"));
        byte[] payload = {42, 43, 44};
        byte[] expectedHeader = ZLinkStreamHeaderCodec.encode(header.withActorSlot(513));
        byte[] expectedFrame = ZLinkStreamFrameCodec.encode(expectedHeader, payload);
        var udpSubmissions = new AtomicInteger();
        var reliableSubmissions = new AtomicInteger();
        var admission =
                new FrameworkStreamOperations.Access() {
                    @Override
                    public CompletionStage<Void> send(
                            StreamSocket socket,
                            RoutingId route,
                            List<Message> parts,
                            Duration timeout) {
                        assertEquals(rid, route);
                        assertArrayEquals(expectedFrame, parts.getFirst().toByteArray());
                        reliableSubmissions.incrementAndGet();
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public boolean sendUnreliable(
                            StreamSocket socket,
                            RoutingId route,
                            int channel,
                            int generation,
                            int headerLength,
                            ByteBuffer body) {
                        assertEquals(rid, route);
                        assertEquals(255, channel);
                        assertEquals(1, generation);
                        assertEquals(expectedHeader.length, headerLength);
                        assertTrue(body.isDirect());
                        byte[] bytes = new byte[body.remaining()];
                        body.get(bytes);
                        assertArrayEquals(
                                expectedFrame,
                                ZLinkStreamFrameCodec.encode(
                                        Arrays.copyOfRange(bytes, 0, headerLength),
                                        Arrays.copyOfRange(bytes, headerLength, bytes.length)));
                        udpSubmissions.incrementAndGet();
                        return udpAccepted;
                    }
                };
        try (var context = Zlink.createContext();
                var raw = context.createStreamSocket();
                var stream =
                        new ZLinkJavaStreamSocket(
                                udpSocket(
                                        raw,
                                        () -> {
                                            throw new AssertionError("Unexpected receive");
                                        }),
                                new ZLinkStateLane(),
                                admission)) {
            ZLinkJavaStreamSocketUnreliableRouteTest.ready(stream, rid, "udp://127.0.0.1:1");
            for (var input : List.of(header, header.withActorSlot(7))) {
                try (var frame = Message.from(ZLinkStreamFrameCodec.encode(input, payload))) {
                    var submitted =
                            stream.sendBoundSessionPushAsync(rid, 513, List.of(frame), 255, 1);
                    if (udpAccepted) {
                        submitted.toCompletableFuture().get(5, TimeUnit.SECONDS);
                    } else {
                        var refusal =
                                assertThrows(
                                        ExecutionException.class,
                                        () ->
                                                submitted
                                                        .toCompletableFuture()
                                                        .get(5, TimeUnit.SECONDS));
                        assertEquals(
                                SubmitResult.NOT_SUPPORTED,
                                ((ZlinkSubmitException) refusal.getCause()).getResult());
                    }
                }
            }
            assertEquals(2, udpSubmissions.get());
            assertEquals(0, reliableSubmissions.get());
        }
    }

    @Test
    void reliableBoundPushPreservesEncodedFrameWhenInsertingTheSlot() throws Exception {
        var rid = RoutingId.from("peer");
        var header =
                new ZLinkStreamHeader(
                        ZLinkStreamMessageKind.SEND,
                        ZLinkStreamCodec.RAW,
                        null,
                        Optional.empty(),
                        "push",
                        Map.of("test", "preserved"));
        byte[] payload = {42, 43, 44};
        byte[] expected = ZLinkStreamFrameCodec.encode(header.withActorSlot(513), payload);
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                new ZLinkStateLane(),
                                (socket, route, parts, timeout) -> {
                                    assertEquals(rid, route);
                                    assertArrayEquals(expected, parts.getFirst().toByteArray());
                                    return CompletableFuture.completedFuture(null);
                                })) {
            for (var input : List.of(header, header.withActorSlot(7))) {
                try (var frame = Message.from(ZLinkStreamFrameCodec.encode(input, payload));
                        var ignored =
                                ZLinkFlowContext.enter(
                                        ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND))) {
                    stream.sendBoundSessionPushAsync(rid, 513, List.of(frame))
                            .toCompletableFuture()
                            .get(5, TimeUnit.SECONDS);
                }
            }
        }
    }

    @Test
    void metadataLookupFailurePropagates(@TempDir Path directory) throws Exception {
        assumeTrue(
                "Linux".equals(System.getProperty("os.name")),
                "The native metadata failure shim uses Linux ELF symbol interposition");
        String searchPath = System.getenv("PATH");
        assumeTrue(
                searchPath != null
                        && Arrays.stream(searchPath.split(File.pathSeparator))
                                .map(entry -> Path.of(entry, "cc"))
                                .anyMatch(
                                        path ->
                                                Files.isRegularFile(path)
                                                        && Files.isExecutable(path)),
                "The native metadata failure shim requires cc on PATH");
        String libraryPath = System.getenv("ZLINK_LIBRARY_PATH");
        Path core;
        if (libraryPath != null && !libraryPath.isBlank()) {
            core = Path.of(libraryPath).toAbsolutePath();
            assumeTrue(
                    Files.isRegularFile(core) && Files.isReadable(core),
                    () -> "ZLINK_LIBRARY_PATH must name a readable Core library: " + core);
        } else {
            String arch =
                    switch (System.getProperty("os.arch")) {
                        case "amd64" -> "x86_64";
                        case "arm64" -> "aarch64";
                        default -> System.getProperty("os.arch");
                    };
            String libraryResource = "/native/linux-" + arch + "/libzlink.so";
            core = directory.resolve("libzlink.so.0");
            try (var resource = Zlink.class.getResourceAsStream(libraryResource)) {
                assumeTrue(
                        resource != null,
                        () ->
                                "Set ZLINK_LIBRARY_PATH or provide the bundled Core "
                                        + libraryResource);
                Files.copy(resource, core);
            }
        }
        Path source = directory.resolve("stream_metadata_failure.c");
        try (var resource = getClass().getResourceAsStream("stream_metadata_failure.c")) {
            assertNotNull(resource, "Missing stream_metadata_failure.c test fixture");
            Files.copy(resource, source);
        }
        Path shim = directory.resolve("stream_metadata_failure.so");
        runMetadataProbe(
                new ProcessBuilder(
                        "cc",
                        "-shared",
                        "-fPIC",
                        "-I../../../../core/include",
                        "-o",
                        shim.toString(),
                        source.toString(),
                        "-Wl,--no-as-needed",
                        core.toString(),
                        "-Wl,-rpath," + core.getParent(),
                        "-ldl"),
                directory.resolve("compile.log"));
        var probe =
                new ProcessBuilder(
                        Path.of(System.getProperty("java.home"), "bin", "java").toString(),
                        "--enable-native-access=ALL-UNNAMED",
                        "-cp",
                        System.getProperty("java.class.path"),
                        MetadataLookupProbe.class.getName());
        probe.environment().put("ZLINK_LIBRARY_PATH", shim.toString());
        runMetadataProbe(probe, directory.resolve("probe.log"));
    }

    private static void runMetadataProbe(ProcessBuilder command, Path output) throws Exception {
        var process = command.redirectErrorStream(true).redirectOutput(output.toFile()).start();
        try {
            assertTrue(process.waitFor(30, TimeUnit.SECONDS), () -> command.command().getFirst());
            assertEquals(0, process.exitValue(), Files.readString(output));
        } finally {
            if (process.isAlive()) {
                process.destroyForcibly();
                process.waitFor();
            }
        }
    }

    public static final class MetadataLookupProbe {
        public static void main(String[] args) throws Exception {
            try (var context = Zlink.createContext()) {
                var raw = context.createStreamSocket();
                try (var stream = new ZLinkJavaStreamSocket(raw, null)) {
                    stream.bind("udp://127.0.0.1:0");
                    var endpoint = URI.create(raw.options().lastEndpoint());
                    try (var client = new Socket(endpoint.getHost(), endpoint.getPort())) {
                        var header = streamHeader(ZLinkStreamMessageKind.SEND, "push");
                        client.getOutputStream()
                                .write(ZLinkStreamFrameCodec.encode(header, new byte[] {42}));
                        assertTrue(stream.waitForReadable(Duration.ofSeconds(5)));
                        var failure = assertThrows(ZlinkConfigException.class, stream::recv);
                        assertEquals(ConfigResult.INVALID_ARGUMENT, failure.getResult());
                    }
                }
            }
        }
    }

    private static ZLinkStreamHeader streamHeader(ZLinkStreamMessageKind kind, String name) {
        return new ZLinkStreamHeader(
                kind,
                ZLinkStreamCodec.RAW,
                null,
                kind == ZLinkStreamMessageKind.RESPONSE ? Optional.of(1L) : Optional.empty(),
                name,
                Map.of());
    }

    private static StreamSocket udpSocket(
            StreamSocket delegate,
            java.util.function.Supplier<StreamSocket.UdpMessageInfo> receive) {
        return (StreamSocket)
                Proxy.newProxyInstance(
                        StreamSocket.class.getClassLoader(),
                        new Class<?>[] {StreamSocket.class},
                        (proxy, method, args) -> {
                            switch (method.getName()) {
                                case "sendUnreliable":
                                    throw new AssertionError("Expected a frame slice");
                                case "udpMessageInfo":
                                    return receive.get();
                                default:
                                    try {
                                        return method.invoke(delegate, args);
                                    } catch (InvocationTargetException failure) {
                                        throw failure.getCause();
                                    }
                            }
                        });
    }

    @Test
    void idleReceiveAndSubmitDoNotPostSocketOwnerTasks() throws Exception {
        AtomicInteger postedTasks = new AtomicInteger();
        try (var context = Zlink.createContext();
                var stream =
                        new ZLinkJavaStreamSocket(
                                context.createStreamSocket(),
                                null,
                                new ZLinkStateLane(
                                        command -> {
                                            postedTasks.incrementAndGet();
                                            command.run();
                                        }));
                Message payload = Message.from(new byte[0])) {
            stream.bind("tcp://127.0.0.1:0");

            assertNull(stream.recv());
            assertEquals(0, postedTasks.get(), "idle receive must not post a socket owner task");
            assertThrows(
                    ZlinkSubmitException.class,
                    () ->
                            stream.send(
                                    RoutingId.from("missing-peer"),
                                    "packet",
                                    List.of(payload),
                                    SendFlags.DONT_WAIT));
            assertEquals(0, postedTasks.get(), "idle submit must not post a socket owner task");
        }
    }

    @Test
    void connectionReadyIsObservedBeforeFirstInboundFrame() throws Exception {
        var ready = new CompletableFuture<RoutingId>();
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            stream.onTransportError(
                    (rid, event, nativeCode, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) {
                            ready.complete(rid);
                        }
                    });
            stream.bind("tcp://127.0.0.1:0");
            var endpoint = java.net.URI.create(stream.lastEndpoint());
            try (var client = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                assertTrue(ready.get(5, TimeUnit.SECONDS).size() > 0);
            }
        }
    }

    @Test
    void countSnapshotDoesNotPublishConnectionButReadyEdgeDoes() throws Exception {
        var events =
                new java.util.ArrayDeque<
                        systems.zlink.framework.runtime.internal.backend
                                .ZLinkBackendSocketMonitorEvent>();
        var rid = RoutingId.from("edge-peer");
        events.add(
                new systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent(
                        MonitorEventType.CONNECTION_READY.name(), Optional.of(rid), "", "", 0));
        events.add(
                new systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent(
                        MonitorEventType.CONNECTION_READY.name(),
                        Optional.of(rid),
                        "",
                        "",
                        systems.zlink.contracts.eventing.MonitorEventFlags.CONNECTION_READY_EDGE
                                .mask()));
        events.add(
                new systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitorEvent(
                        MonitorEventType.DISCONNECTED.name(), Optional.of(rid), "", "", 0, 4));
        var delivered = new java.util.ArrayList<MonitorEventType>();
        var values = new java.util.ArrayList<Integer>();
        var monitorType =
                systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor.class;
        var eventMonitor =
                (systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor)
                        java.lang.reflect.Proxy.newProxyInstance(
                                monitorType.getClassLoader(),
                                new Class<?>[] {monitorType},
                                (proxy, method, args) ->
                                        switch (method.getName()) {
                                            case "isClosed" -> events.isEmpty();
                                            case "waitForReadable" -> true;
                                            case "recvDontWait" -> events.remove();
                                            default -> throw new AssertionError(method.getName());
                                        });
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler
                    callback =
                            (peer, event, nativeCode, message) -> {
                                delivered.add(event);
                                values.add(nativeCode);
                            };
            stream.receiveMonitorEvents(eventMonitor, callback)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(
                    List.of(MonitorEventType.CONNECTION_READY, MonitorEventType.DISCONNECTED),
                    delivered);
            assertEquals(List.of(0, 4), values);
        }
    }

    @Test
    void unexpectedMonitorReceiveFailureIsLogged() throws Exception {
        var failure = new CompletableFuture<Throwable>();
        var logger = java.util.logging.Logger.getLogger(ZLinkJavaStreamSocket.class.getName());
        var logHandler =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getThrown() != null) {
                            failure.complete(record.getThrown());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(logHandler);
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            var injected = new IllegalStateException("injected monitor wait failure");
            var monitorType =
                    systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor
                            .class;
            var eventMonitor =
                    (systems.zlink.framework.runtime.internal.backend.ZLinkBackendSocketMonitor)
                            java.lang.reflect.Proxy.newProxyInstance(
                                    monitorType.getClassLoader(),
                                    new Class<?>[] {monitorType},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("isClosed")) {
                                            return false;
                                        }
                                        throw injected;
                                    });
            systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamErrorHandler
                    callback = (rid, event, nativeCode, message) -> {};
            stream.receiveMonitorEvents(eventMonitor, callback)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            assertEquals(injected, failure.get(5, TimeUnit.SECONDS));
        } finally {
            logger.removeHandler(logHandler);
        }
    }

    @Test
    void failedConnectionCallbackDisconnectsOnlyThatPeerAndMonitorContinues() throws Exception {
        var firstReady = new CompletableFuture<RoutingId>();
        var secondReady = new CompletableFuture<RoutingId>();
        var readyCount = new java.util.concurrent.atomic.AtomicInteger();
        var secondDisconnected = new CompletableFuture<RoutingId>();
        var callbackFailure = new IllegalStateException("injected Session creation failure");
        var recordedFailure = new CompletableFuture<Throwable>();
        var receiveFailure = new AtomicReference<String>();
        var logger = java.util.logging.Logger.getLogger(ZLinkJavaStreamSocket.class.getName());
        var logHandler =
                new java.util.logging.Handler() {
                    @Override
                    public void publish(java.util.logging.LogRecord record) {
                        if (record.getThrown()
                                instanceof
                                systems.zlink.contracts.errors.ZlinkRecvException recvFailure) {
                            receiveFailure.set(
                                    recvFailure.getResult()
                                            + "/errno="
                                            + recvFailure.getNativeErrno());
                        }
                        if (record.getThrown() == callbackFailure) {
                            recordedFailure.complete(record.getThrown());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.addHandler(logHandler);
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null)) {
            stream.onTransportError(
                    (rid, event, nativeCode, message) -> {
                        if (event == MonitorEventType.CONNECTION_READY) {
                            readyCount.incrementAndGet();
                            if (firstReady.complete(rid)) {
                                throw callbackFailure;
                            }
                            if (!rid.equals(firstReady.getNow(null))) {
                                secondReady.complete(rid);
                            }
                        } else if (event == MonitorEventType.DISCONNECTED
                                && secondReady.isDone()
                                && rid.equals(secondReady.getNow(null))) {
                            secondDisconnected.complete(rid);
                        }
                    });
            stream.bind("tcp://127.0.0.1:0");
            var endpoint = java.net.URI.create(stream.lastEndpoint());
            try (var first = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                firstReady.get(5, TimeUnit.SECONDS);
                first.setSoTimeout((int) Duration.ofSeconds(5).toMillis());
                assertEquals(-1, first.getInputStream().read());
                assertEquals(callbackFailure, recordedFailure.get(5, TimeUnit.SECONDS));
                try (var second = new java.net.Socket(endpoint.getHost(), endpoint.getPort())) {
                    secondReady.get(5, TimeUnit.SECONDS);
                }
                try {
                    assertEquals(secondReady.get(), secondDisconnected.get(5, TimeUnit.SECONDS));
                } catch (TimeoutException failure) {
                    throw new AssertionError(
                            "monitor receiver failure: " + receiveFailure.get(), failure);
                }
                assertEquals(2, readyCount.get());
            }
        } finally {
            logger.removeHandler(logHandler);
        }
    }

    @Test
    void asyncSendReturnsBeforeTheSocketStateLaneCanStartAdmission() throws Exception {
        CountDownLatch laneEntered = new CountDownLatch(1);
        CountDownLatch releaseLane = new CountDownLatch(1);
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node);
                Message payload = Message.from(new byte[0])) {
            ZLinkStateLane stateLane = stream.stateLane;
            CompletionStage<Void> laneBlocker =
                    stateLane.runAsync(
                            () -> {
                                laneEntered.countDown();
                                try {
                                    if (!releaseLane.await(5, TimeUnit.SECONDS)) {
                                        throw new AssertionError(
                                                "socket state lane was not released");
                                    }
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(
                                            "socket state lane wait was interrupted", interrupted);
                                }
                            });
            assertTrue(laneEntered.await(1, TimeUnit.SECONDS));

            ZLinkStreamHeader header =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.CONTROL,
                            ZLinkStreamCodec.RAW,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "$zlink.heartbeat.pong",
                            Map.of(),
                            Optional.empty());
            AtomicReference<Thread> invocationThread = new AtomicReference<>();
            CompletableFuture<CompletionStage<Void>> invocation =
                    CompletableFuture.supplyAsync(
                            () -> {
                                invocationThread.set(Thread.currentThread());
                                return stream.sendAsync(
                                        RoutingId.from("pending-lane-peer"),
                                        header,
                                        List.of(payload));
                            });

            CompletionStage<Void> submission = null;
            boolean returnedBeforeRelease = true;
            String blockedAt = "";
            try {
                submission = invocation.get(1, TimeUnit.SECONDS);
            } catch (TimeoutException blocked) {
                returnedBeforeRelease = false;
                blockedAt = Arrays.toString(invocationThread.get().getStackTrace());
            } finally {
                releaseLane.countDown();
                if (submission == null) {
                    submission = invocation.get(1, TimeUnit.SECONDS);
                }
                laneBlocker.toCompletableFuture().get(1, TimeUnit.SECONDS);
            }

            assertTrue(
                    returnedBeforeRelease,
                    "async STREAM send waited for the socket state lane: " + blockedAt);
        }
    }

    @Test
    void asyncBoundSessionPushReturnsBeforeTheSocketStateLaneCanStartAdmission() throws Exception {
        CountDownLatch laneEntered = new CountDownLatch(1);
        CountDownLatch releaseLane = new CountDownLatch(1);
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node);
                Message frame = Message.from("bound-session-frame")) {
            ZLinkStateLane stateLane = stream.stateLane;
            CompletionStage<Void> laneBlocker =
                    stateLane.runAsync(
                            () -> {
                                laneEntered.countDown();
                                try {
                                    if (!releaseLane.await(5, TimeUnit.SECONDS)) {
                                        throw new AssertionError(
                                                "socket state lane was not released");
                                    }
                                } catch (InterruptedException interrupted) {
                                    Thread.currentThread().interrupt();
                                    throw new AssertionError(
                                            "socket state lane wait was interrupted", interrupted);
                                }
                            });
            assertTrue(laneEntered.await(1, TimeUnit.SECONDS));

            AtomicReference<Thread> invocationThread = new AtomicReference<>();
            CompletableFuture<CompletionStage<Void>> invocation =
                    CompletableFuture.supplyAsync(
                            () -> {
                                invocationThread.set(Thread.currentThread());
                                return stream.sendBoundSessionPushAsync(
                                        RoutingId.from("pending-bound-session-peer"),
                                        List.of(frame));
                            });

            CompletionStage<Void> submission = null;
            boolean returnedBeforeRelease = true;
            String blockedAt = "";
            try {
                submission = invocation.get(1, TimeUnit.SECONDS);
            } catch (TimeoutException blocked) {
                returnedBeforeRelease = false;
                blockedAt = Arrays.toString(invocationThread.get().getStackTrace());
            } finally {
                releaseLane.countDown();
                if (submission == null) {
                    try {
                        submission = invocation.get(1, TimeUnit.SECONDS);
                    } catch (ExecutionException synchronousSendFailure) {
                        // The pre-fix path reaches native send inline after the
                        // lane is released. The assertion below owns the
                        // synchronous-wait failure this test is detecting.
                    }
                }
                laneBlocker.toCompletableFuture().get(1, TimeUnit.SECONDS);
            }

            assertTrue(
                    returnedBeforeRelease,
                    "async bound Session push waited for the socket state lane: " + blockedAt);
        }
    }

    @Test
    void asyncBoundActorRelayPreservesTheStreamHeaderFrame() throws Exception {
        RoutingId nodeRid = RoutingId.from("async-stream-node");
        RoutingId sessionRid = RoutingId.from("async-stream-session");
        CompletableFuture<List<ZLinkBackendActorReceived>> delivered = new CompletableFuture<>();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node)) {
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid + "-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            delivered.complete(List.copyOf(info.actorMessages()));
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("async-stream-actor", create);
            }
            stream.startSessionService();
            stream.bindActor(sessionRid, actor, 1, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            stream.publishBoundActor(sessionRid, actor.actorId());
            ZLinkStreamHeader header =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.SEND,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "BoundSessionBind",
                            Map.of("trace", "async"));

            try (Message body = Message.from("payload")) {
                stream.relayBoundActorAsync(sessionRid, actor.actorId(), header, List.of(body))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
            }

            List<ZLinkBackendActorReceived> frames = delivered.get(1, TimeUnit.SECONDS);
            try {
                assertEquals(2, frames.size());
                ZLinkStreamHeader receivedHeader =
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                frames.getFirst().message().toByteArray());
                assertEquals(header, receivedHeader);
                assertEquals("payload", frames.getLast().message().toUtf8String());
            } finally {
                frames.forEach(ZLinkBackendActorReceived::close);
            }
        }
    }

    @Test
    void asyncBoundActorRelayPreservesAnAlreadyAcceptedSessionSequence() throws Exception {
        RoutingId nodeRid = RoutingId.from("explicit-sequence-node");
        RoutingId sessionRid = RoutingId.from("explicit-sequence-session");
        CompletableFuture<List<ZLinkBackendActorReceived>> delivered = new CompletableFuture<>();
        try (var context = Zlink.createContext();
                var node = new ZLinkJavaRawMeshNode(context, "mesh");
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), node)) {
            node.setRoutingId(nodeRid);
            node.setBind("inproc://" + nodeRid + "-" + System.nanoTime());
            node.start();
            ZLinkTestSessionOwners.install(node);
            ZLinkBackendSpot entry = node.spotNode().entrySpot();
            entry.onDispatchEvent(
                    info -> {
                        if (info.event() == ZLinkBackendSpotDispatchEvent.ACTOR_READABLE) {
                            delivered.complete(List.copyOf(info.actorMessages()));
                        }
                    });
            ZLinkBackendActorRef actor;
            try (Message create = Message.from("create")) {
                actor = node.spotNode().createActor("explicit-sequence-actor", create);
            }
            stream.startSessionService();
            stream.bindActor(sessionRid, actor, 1, 1)
                    .submit(Duration.ofSeconds(1))
                    .toCompletableFuture()
                    .get(1, TimeUnit.SECONDS);
            stream.publishBoundActor(sessionRid, actor.actorId());
            ZLinkStreamHeader header =
                    new ZLinkStreamHeader(
                            ZLinkStreamMessageKind.SEND,
                            ZLinkStreamCodec.JSON,
                            EnumSet.noneOf(ZLinkStreamHeaderFlag.class),
                            Optional.empty(),
                            "ExplicitSequence",
                            Map.of());

            try (Message body = Message.from("payload")) {
                stream.relayBoundActorAsync(sessionRid, actor.actorId(), 73, header, List.of(body))
                        .toCompletableFuture()
                        .get(1, TimeUnit.SECONDS);
            }

            List<ZLinkBackendActorReceived> frames = delivered.get(1, TimeUnit.SECONDS);
            try {
                assertEquals(2, frames.size());
                assertEquals(
                        header,
                        ZLinkStreamHeaderCodec.decodeOrPlain(
                                frames.getFirst().message().toByteArray()));
                assertEquals("payload", frames.getLast().message().toUtf8String());
            } finally {
                frames.forEach(ZLinkBackendActorReceived::close);
            }

            try (Message duplicate = Message.from("duplicate")) {
                ExecutionException failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        stream.relayBoundActorAsync(
                                                        sessionRid,
                                                        actor.actorId(),
                                                        73,
                                                        header,
                                                        List.of(duplicate))
                                                .toCompletableFuture()
                                                .get(1, TimeUnit.SECONDS));
                ZlinkSubmitException rejected = (ZlinkSubmitException) failure.getCause();
                assertEquals(SubmitResult.NOT_ADMITTED, rejected.getResult());
            }
        }
    }
}
