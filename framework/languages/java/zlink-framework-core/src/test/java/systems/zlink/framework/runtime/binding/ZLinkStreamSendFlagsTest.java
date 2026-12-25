package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.function.Executable;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeader;
import systems.zlink.framework.runtime.streams.ZLinkStreamHeaderCodec;

import java.io.DataInputStream;
import java.net.InetSocketAddress;
import java.net.Socket;
import java.net.URI;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

/** Send flags of the synchronous STREAM operations on a real STREAM socket. */
final class ZLinkStreamSendFlagsTest {
    private static final ZLinkStreamHeader HEADER =
            new ZLinkStreamHeader("push", Map.of(), Optional.empty());
    private static final int MAXIMUM_RECORDS = 2048;

    @Test
    void dontWaitToDisconnectedPeerIsNotConnected() throws Exception {
        try (var context = Zlink.createContext();
                var stream = new ZLinkJavaStreamSocket(context.createStreamSocket(), null);
                var name = Message.from("push");
                var body = Message.from("body")) {
            var rid = connectAndDisconnect(stream);
            var flags = SendFlags.DONT_WAIT;
            assertAll(
                    notConnected("send parts", () -> stream.send(rid, List.of(name, body), flags)),
                    notConnected(
                            "send packet", () -> stream.send(rid, "push", List.of(body), flags)),
                    notConnected(
                            "send header", () -> stream.send(rid, HEADER, List.of(body), flags)),
                    notConnected(
                            "reply packet",
                            () -> stream.reply(rid, 1, "push", List.of(body), flags)),
                    notConnected(
                            "reply header", () -> stream.reply(rid, HEADER, List.of(body), flags)),
                    notConnected("bound push", () -> boundPush(stream, rid, body, flags)),
                    notConnected(
                            "bound push with slot",
                            () -> {
                                try (var frame =
                                        ZLinkJavaStreamFraming.frame(HEADER, List.of(body))) {
                                    stream.sendBoundSessionPush(rid, 1, List.of(frame), flags);
                                }
                            }));
        }
    }

    @Test
    void blockingSendToDisconnectedPeerIsNotConnected() throws Exception {
        try (var context = Zlink.createContext()) {
            context.options().autoHwmEnabled(false);
            var nativeSocket = context.createStreamSocket();
            nativeSocket.options().sendTimeout(Duration.ofSeconds(5));
            try (var stream = new ZLinkJavaStreamSocket(nativeSocket, null);
                    var body = Message.from("body")) {
                var rid = connectAndDisconnect(stream);
                assertAll(
                        notConnected(
                                "send header",
                                () -> stream.send(rid, HEADER, List.of(body), SendFlags.NONE)),
                        notConnected(
                                "bound push", () -> boundPush(stream, rid, body, SendFlags.NONE)));
            }
        }
    }

    @Test
    void blockingSendToAPeerThatDoesNotReadEndsAsBackpressured() throws Exception {
        assertSentUntilBackpressured(
                (stream, rid, body) -> stream.send(rid, HEADER, List.of(body), SendFlags.NONE));
    }

    @Test
    void blockingBoundPushToAPeerThatDoesNotReadEndsAsBackpressured() throws Exception {
        assertSentUntilBackpressured(
                (stream, rid, body) -> boundPush(stream, rid, body, SendFlags.NONE));
    }

    /** The transport still takes records for a while. Each one counts as sent until a refusal. */
    private static void assertSentUntilBackpressured(BlockingSend send) throws Exception {
        var ready = new CompletableFuture<RoutingId>();
        try (var context = Zlink.createContext()) {
            context.options().autoHwmEnabled(false);
            var nativeSocket = context.createStreamSocket();
            nativeSocket.options().sendHwm(256 * 1024);
            nativeSocket.options().sendTimeout(Duration.ofMillis(50));
            try (var stream = new ZLinkJavaStreamSocket(nativeSocket, null);
                    var body = Message.from(new byte[32 * 1024]);
                    var client = new Socket()) {
                stream.onTransportError(
                        (rid, event, nativeCode, message) -> {
                            if (event == MonitorEventType.CONNECTION_READY) ready.complete(rid);
                        });
                stream.bind("tcp://127.0.0.1:0");
                client.setReceiveBufferSize(64 * 1024);
                client.connect(address(stream));
                var rid = ready.get(5, TimeUnit.SECONDS);

                assertTrue(send.send(stream, rid, body), "the first record must be sent");
                var refused =
                        assertThrows(
                                ZlinkSubmitException.class,
                                () -> {
                                    for (int record = 1; record < MAXIMUM_RECORDS; record++) {
                                        assertTrue(send.send(stream, rid, body));
                                    }
                                });
                assertEquals(SubmitResult.BACKPRESSURED, refused.getResult());
            }
        }
    }

    @FunctionalInterface
    private interface BlockingSend {
        boolean send(ZLinkJavaStreamSocket stream, RoutingId rid, Message body);
    }

    @Test
    void backpressuredDontWaitIsRefusedAndNotSentLater() throws Exception {
        var ready = new CompletableFuture<RoutingId>();
        try (var context = Zlink.createContext()) {
            context.options().autoHwmEnabled(false);
            var nativeSocket = context.createStreamSocket();
            nativeSocket.options().sendHwm(256 * 1024);
            nativeSocket.options().sendTimeout(Duration.ofSeconds(5));
            try (var stream = new ZLinkJavaStreamSocket(nativeSocket, null);
                    var body = Message.from(new byte[32 * 1024]);
                    var client = new Socket()) {
                stream.onTransportError(
                        (rid, event, nativeCode, message) -> {
                            if (event == MonitorEventType.CONNECTION_READY) ready.complete(rid);
                        });
                stream.bind("tcp://127.0.0.1:0");
                client.setReceiveBufferSize(64 * 1024);
                client.setSoTimeout(5_000);
                client.connect(address(stream));
                var rid = ready.get(5, TimeUnit.SECONDS);

                int accepted = 0;
                while (stream.send(rid, "fill-" + accepted, List.of(body), SendFlags.DONT_WAIT)) {
                    accepted++;
                    assertTrue(accepted < MAXIMUM_RECORDS, "the peer never became backpressured");
                }
                assertTrue(accepted > 0, "the first record must be accepted");
                for (int index = 0; index < accepted; index++) {
                    assertEquals("fill-" + index, readName(client));
                }
                // These waits drain the completion queue, where a retained record would be
                // resubmitted.
                for (int round = 0; round < 5; round++) {
                    stream.waitForReadable(Duration.ofMillis(50));
                }
                assertTrue(stream.send(rid, "last", List.of(body), SendFlags.NONE));
                assertEquals("last", readName(client), "a refused record was sent later");
            }
        }
    }

    private static boolean boundPush(
            ZLinkJavaStreamSocket stream, RoutingId rid, Message body, SendFlags flags) {
        try (var frame = ZLinkJavaStreamFraming.frame(HEADER, List.of(body))) {
            return stream.sendBoundSessionPush(rid, List.of(frame), flags);
        }
    }

    private static Executable notConnected(String path, Executable send) {
        return () ->
                assertEquals(
                        SubmitResult.NOT_CONNECTED,
                        assertThrows(ZlinkSubmitException.class, send, path).getResult(),
                        path);
    }

    private static RoutingId connectAndDisconnect(ZLinkJavaStreamSocket stream) throws Exception {
        var ready = new CompletableFuture<RoutingId>();
        var disconnected = new CompletableFuture<RoutingId>();
        stream.onTransportError(
                (rid, event, nativeCode, message) -> {
                    if (event == MonitorEventType.CONNECTION_READY) {
                        ready.complete(rid);
                    } else if (event == MonitorEventType.DISCONNECTED) {
                        disconnected.complete(rid);
                    }
                });
        stream.bind("tcp://127.0.0.1:0");
        RoutingId rid;
        try (var client = new Socket()) {
            client.connect(address(stream));
            rid = ready.get(5, TimeUnit.SECONDS);
        }
        assertEquals(rid, disconnected.get(5, TimeUnit.SECONDS));
        return rid;
    }

    private static InetSocketAddress address(ZLinkJavaStreamSocket stream) {
        var endpoint = URI.create(stream.lastEndpoint());
        return new InetSocketAddress(endpoint.getHost(), endpoint.getPort());
    }

    private static String readName(Socket client) throws Exception {
        var input = new DataInputStream(client.getInputStream());
        byte[] header = new byte[input.readUnsignedShort()];
        byte[] body = new byte[input.readInt()];
        input.readFully(header);
        input.readFully(body);
        return ZLinkStreamHeaderCodec.decodeOrPlain(header).name();
    }
}
