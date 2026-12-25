package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.handlers.ZLinkPacket;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.streams.ZLinkStreamFrameCodec;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.testsupport.ZLinkStreamTestFrames;

import java.net.Socket;
import java.nio.charset.StandardCharsets;
import java.util.concurrent.BlockingQueue;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/**
 * Unreliable sends and kind 6 receives over a real TCP connection and Core's per-connection
 * unreliable queue (stream-connector spec 4.2, 5.1; core spec 08-stream 4.1).
 */
final class StreamUnreliableKindSixTest {
    @ZLinkPacket("UnreliablePushed")
    public record Pushed(String value) {}

    private static final BlockingQueue<String> DISPATCHED = new LinkedBlockingQueue<>();
    private static final AtomicReference<CompletableFuture<Throwable>> BIG_RESULT =
            new AtomicReference<>();

    public static final class UnreliableSession implements ZLinkSession {
        private final ZLinkSessionContext context;

        public UnreliableSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage payload) {
            DISPATCHED.add(dispatch.packetName());
            switch (dispatch.packetName()) {
                case "Push" -> {
                    var call = context.client().send(new Pushed("hello"));
                    call.unreliable(3);
                    return call.submit();
                }
                case "PushCompressed" -> {
                    var call = context.client().send(new Pushed("x".repeat(2000)));
                    call.compress();
                    return call.submit();
                }
                case "PushMetadata" -> {
                    var call = context.client().send(new Pushed("hello"));
                    call.metadata("test-key", "test-value");
                    return call.submit();
                }
                case "SubmissionLifecycle" -> {
                    var call = context.client().send(new Pushed("hello"));
                    return call.submit()
                            .thenRun(
                                    () -> {
                                        assertDuplicate(
                                                () -> call.submit().toCompletableFuture().join());
                                        var modified = call.compress();
                                        assertSame(call, modified);
                                        assertDuplicate(
                                                () ->
                                                        modified.submit()
                                                                .toCompletableFuture()
                                                                .join());
                                    })
                            .whenComplete((ignored, failure) -> BIG_RESULT.get().complete(failure));
                }
                case "InvalidSubmissionLifecycle" -> {
                    try {
                        var call =
                                context.client().send(new Pushed("hello")).unreliable(3).compress();
                        assertThrows(IllegalArgumentException.class, call::submit);
                        assertDuplicate(() -> call.submit().toCompletableFuture().join());
                        BIG_RESULT.get().complete(null);
                    } catch (AssertionError failure) {
                        BIG_RESULT.get().complete(failure);
                    }
                }
                case "PushBig" ->
                        context.client()
                                .send(new Pushed("x".repeat(2000)))
                                .unreliable(3)
                                .submit()
                                .whenComplete(
                                        (ignored, failure) -> BIG_RESULT.get().complete(failure));
                case "Ping" -> context.client().reply("pong").submit();
                default -> {}
            }
            return CompletableFuture.completedFuture(null);
        }
    }

    @Test
    void shutdownWithIdleClients() throws Exception {
        long empty = shutdownNanos(0);
        long connected = shutdownNanos(100);
        System.out.printf("STREAM shutdown ns empty=%d clients100=%d%n", empty, connected);
        assertTrue(Math.abs(connected - empty) <= TimeUnit.SECONDS.toNanos(2));
    }

    private static long shutdownNanos(int count) throws Exception {
        var clients = new java.util.ArrayList<Socket>();
        try (var runtime = start()) {
            int port = StreamSessionTest.streamPort(runtime);
            for (int i = 0; i < count; i++) {
                var client = new Socket("127.0.0.1", port);
                clients.add(client);
                client.getOutputStream().write(send("Prime", false, 0, null, 0));
            }
            for (int i = 0; i < count; i++) {
                assertEquals("Prime", DISPATCHED.poll(5, TimeUnit.SECONDS));
            }
            long start = System.nanoTime();
            var result =
                    runtime.shutdown(java.time.Duration.ofSeconds(30))
                            .toCompletableFuture()
                            .get(31, TimeUnit.SECONDS);
            long elapsed = System.nanoTime() - start;
            assertEquals(
                    systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome.STOPPED,
                    result.outcome());
            assertEquals(
                    systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason.NONE,
                    result.reason());
            return elapsed;
        } finally {
            for (Socket client : clients) client.close();
        }
    }

    private static ZLinkFrameworkRuntime start() {
        Zlink.version();
        DISPATCHED.clear();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.configureStreamCompression().useLz4();
        var stream = options.addStreamNode("gateway");
        stream.bind("tcp://127.0.0.1:0");
        stream.registerSession(UnreliableSession.class);
        return RuntimeTestSupport.startFramework(options, new ZLinkJavaBackendAdapterFactory());
    }

    /**
     * A Send frame with a hand-built header, so the wire bytes do not depend on the codec under
     * test: marker 0xF2, kind (1 Send or 6 Unreliable), codec RAW, flags, then for kind 6 the
     * channel u8 and binding_generation u16 (spec 4.2), packet name, and the actor slot last.
     */
    private static byte[] send(
            String name, boolean unreliable, int channel, Integer slot, int generation) {
        byte[] nameBytes = name.getBytes(StandardCharsets.UTF_8);
        java.io.ByteArrayOutputStream header = new java.io.ByteArrayOutputStream();
        header.write(0xF2);
        header.write(unreliable ? 6 : 1);
        header.write(0);
        header.write(slot == null ? 0 : 0x20);
        if (unreliable) {
            header.write(channel);
            header.write(generation >> 8);
            header.write(generation);
        }
        header.write(nameBytes.length);
        header.writeBytes(nameBytes);
        if (slot != null) {
            header.write(slot >> 8);
            header.write(slot);
        }
        return ZLinkStreamFrameCodec.encode(
                header.toByteArray(), "{}".getBytes(StandardCharsets.UTF_8));
    }

    @Test
    void tcpUnreliableSendReachesTheClientAsKindSixThroughCore() throws Exception {
        try (ZLinkFrameworkRuntime runtime = start();
                Socket client = new Socket("127.0.0.1", StreamSessionTest.streamPort(runtime))) {
            client.setSoTimeout(StreamSessionTest.CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(send("Push", false, 0, null, 0));
            client.getOutputStream().flush();

            var frame = ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
            assertEquals(6, Byte.toUnsignedInt(frame.headerBytes()[1]), "wire kind 6");
            byte[] header = frame.headerBytes();
            assertEquals(0xF2, Byte.toUnsignedInt(header[0]));
            assertEquals(3, Byte.toUnsignedInt(header[4]), "channel");
            assertEquals(
                    0,
                    Byte.toUnsignedInt(header[5]) << 8 | Byte.toUnsignedInt(header[6]),
                    "binding generation");
            assertEquals(
                    "UnreliablePushed",
                    new String(header, 8, Byte.toUnsignedInt(header[7]), StandardCharsets.UTF_8));
            assertEquals("{\"value\":\"hello\"}", new String(frame.body(), StandardCharsets.UTF_8));
        }
    }

    @Test
    void tcpCompressSurvivesDiscardedReturnValue() throws Exception {
        var frame = readPush("PushCompressed");
        assertEquals(0x04, Byte.toUnsignedInt(frame.headerBytes()[3]) & 0x04, "compression flag");
    }

    @Test
    void tcpMetadataSurvivesDiscardedReturnValue() throws Exception {
        var frame = readPush("PushMetadata");
        assertEquals(
                "test-value",
                ZLinkStreamHeaderCodec.decodeOrPlain(frame.headerBytes())
                        .metadata()
                        .get("test-key"));
    }

    private static ZLinkStreamTestFrames.Frame readPush(String packet) throws Exception {
        try (ZLinkFrameworkRuntime runtime = start();
                Socket client = new Socket("127.0.0.1", StreamSessionTest.streamPort(runtime))) {
            client.setSoTimeout(StreamSessionTest.CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(send(packet, false, 0, null, 0));
            client.getOutputStream().flush();
            return ZLinkStreamTestFrames.readSkippingHeartbeatPings(client);
        }
    }

    private static void assertDuplicate(Runnable submit) {
        var failure = assertThrows(CompletionException.class, submit::run);
        assertEquals(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                ((ZLinkFrameworkException) failure.getCause()).kind());
    }

    @Test
    void secondSubmitIsRejectedAndModifiersRemainCallableAfterSubmit() throws Exception {
        BIG_RESULT.set(new CompletableFuture<>());
        readPush("SubmissionLifecycle");
        assertNull(BIG_RESULT.get().get(5, TimeUnit.SECONDS));
    }

    @Test
    void secondSubmitAfterInvalidOptions() throws Exception {
        BIG_RESULT.set(new CompletableFuture<>());
        try (ZLinkFrameworkRuntime runtime = start();
                Socket client = new Socket("127.0.0.1", StreamSessionTest.streamPort(runtime))) {
            client.getOutputStream().write(send("InvalidSubmissionLifecycle", false, 0, null, 0));
            client.getOutputStream().flush();
            assertNull(BIG_RESULT.get().get(5, TimeUnit.SECONDS));
        }
    }

    @Test
    void tcpUnreliableOverTheCoreLimitFailsInsteadOfFallingBackToReliable() throws Exception {
        try (ZLinkFrameworkRuntime runtime = start();
                Socket client = new Socket("127.0.0.1", StreamSessionTest.streamPort(runtime))) {
            client.setSoTimeout(StreamSessionTest.CLIENT_TIMEOUT_MILLIS);
            BIG_RESULT.set(new CompletableFuture<>());
            client.getOutputStream().write(send("PushBig", false, 0, null, 0));
            client.getOutputStream().flush();
            Throwable failure = BIG_RESULT.get().get(5, TimeUnit.SECONDS);
            assertTrue(failure != null, "an oversize unreliable send fails");

            // Nothing arrived reliably: the next frame the client reads is the reply to Ping.
            client.getOutputStream()
                    .write(
                            ZLinkStreamFrameCodec.encode(
                                    StreamSessionTest.requestHeader(5L, "Ping"),
                                    new byte[] {'{', '}'}));
            client.getOutputStream().flush();
            StreamSessionTest.assertReply(client, 5L, "\"pong\"");
        }
    }

    @Test
    void kindSixFromTheClientReachesTheSendHandlerAndStaleGenerationsAreDropped() throws Exception {
        try (ZLinkFrameworkRuntime runtime = start();
                Socket client = new Socket("127.0.0.1", StreamSessionTest.streamPort(runtime))) {
            client.setSoTimeout(StreamSessionTest.CLIENT_TIMEOUT_MILLIS);
            client.getOutputStream().write(send("Note", true, 9, null, 0));
            // a slot that was never bound: dropped and counted, the connection stays
            client.getOutputStream().write(send("Stale", true, 9, 1, 1));
            client.getOutputStream()
                    .write(
                            ZLinkStreamFrameCodec.encode(
                                    StreamSessionTest.requestHeader(6L, "Ping"),
                                    new byte[] {'{', '}'}));
            client.getOutputStream().flush();
            StreamSessionTest.assertReply(client, 6L, "\"pong\"");
            assertEquals("Note", DISPATCHED.poll(1, TimeUnit.SECONDS));
            assertEquals("Ping", DISPATCHED.poll(1, TimeUnit.SECONDS));
            assertTrue(DISPATCHED.isEmpty(), "the stale-slot packet was not dispatched");
        }
    }
}
