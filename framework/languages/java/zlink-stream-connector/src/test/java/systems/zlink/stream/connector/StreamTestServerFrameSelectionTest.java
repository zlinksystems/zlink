package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertSame;

import org.junit.jupiter.api.Test;

import java.util.ArrayDeque;
import java.util.Map;
import java.util.concurrent.CompletableFuture;

final class StreamTestServerFrameSelectionTest {
    @Test
    void answersHeartbeatAndReturnsApplicationFrame() {
        var ping =
                frame(
                        ZLinkStreamWireProtocol.KIND_CONTROL,
                        ZLinkStreamReceiveDispatcher.HEARTBEAT_PING_NAME);
        var application = frame(ZLinkStreamWireProtocol.KIND_SEND, "Payload");
        var frames = new ArrayDeque<TcpStreamConnectorTestServer.ReceivedFrame>();
        frames.add(ping);
        frames.add(application);
        var sent = new ArrayDeque<ZLinkStreamWireProtocol.Header>();

        var result =
                TcpStreamConnectorTestServer.readApplicationFrameAsync(
                                () -> CompletableFuture.completedFuture(frames.remove()),
                                (header, payload) -> {
                                    sent.add(header);
                                    assertArrayEquals(new byte[0], payload);
                                    return CompletableFuture.completedFuture(null);
                                })
                        .join();
        assertSame(application, result);
        assertEquals(1, sent.size());
        assertEquals(ZLinkStreamWireProtocol.KIND_CONTROL, sent.getFirst().kind());
        assertEquals(ZLinkStreamReceiveDispatcher.HEARTBEAT_PONG_NAME, sent.getFirst().name());
    }

    @Test
    void returnsOtherControlFrameWithoutAnswering() {
        var control = frame(ZLinkStreamWireProtocol.KIND_CONTROL, "$zlink.other");
        var result =
                TcpStreamConnectorTestServer.readApplicationFrameAsync(
                                () -> CompletableFuture.completedFuture(control),
                                (header, payload) -> {
                                    throw new AssertionError("unexpected reply");
                                })
                        .join();
        assertSame(control, result);
    }

    private static TcpStreamConnectorTestServer.ReceivedFrame frame(int kind, String name) {
        return new TcpStreamConnectorTestServer.ReceivedFrame(
                new ZLinkStreamWireProtocol.Header(
                        kind, ZLinkStreamWireProtocol.CODEC_RAW, 0, null, name, Map.of(), null),
                new byte[0]);
    }
}
