package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

import static systems.zlink.stream.connector.ConnectorTestAwait.await;
import static systems.zlink.stream.connector.ConnectorTestAwait.awaitCompletion;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;

import java.util.Map;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

final class ZLinkStreamUnreliableSendTest {
    @Test
    void tcpReceivesLatestPendingPacketForEachChannel() throws Exception {
        try (var server = new TcpStreamConnectorTestServer()) {
            var options = server.options(ZLinkStreamDispatchMode.IMMEDIATE);
            verifyLatest(
                    options,
                    ZLinkNettyTransportConnection.opener(
                            ZLinkStreamConnectorConfiguration.from(options)),
                    server::readApplicationFrameAsync);
        }
    }

    @Test
    void webSocketReceivesLatestPendingPacketForEachChannel() throws Exception {
        try (var server = new WebSocketStreamConnectorTestServer()) {
            verifyLatest(
                    server.options(ZLinkStreamDispatchMode.IMMEDIATE),
                    () ->
                            ZLinkWebSocketTransportConnection.connectStage(
                                    ZLinkStreamExecutionResources.webSocketClient(false),
                                    server.endpoint()),
                    server::readApplicationFrameAsync);
        }
    }

    private static void verifyLatest(
            ZLinkStreamConnectorOptions options,
            Supplier<CompletionStage<? extends ZLinkStreamTransportConnection>> opener,
            Supplier<CompletionStage<TcpStreamConnectorTestServer.ReceivedFrame>> receive)
            throws Exception {
        var gate = new ScriptedStreamTransport.Gate();
        var connector =
                new DefaultZLinkStreamConnector(
                        options,
                        () -> opener.get().thenApply(transport -> holdFirstWrite(transport, gate)));
        try {
            await(connector.connect());
            var blocking = connector.send(payload("block", 1)).submit();
            gate.awaitEntered();
            assertFalse(blocking.toCompletableFuture().isDone());

            var raw = connector.send(payload("old", 1));
            assertSame(raw, raw.unreliable(0));
            awaitStage(raw.submit());
            var typed = connector.send("other", "value");
            assertSame(typed, typed.unreliable(255));
            awaitStage(typed.submit());
            // Kind 6 raw header for "x" occupies 9 bytes. The frame prefix is outside the cap.
            awaitStage(connector.send(payload("x", 881)).unreliable(0).submit());
            assertRejected(connector.send(payload("x", 882)).unreliable(0).submit());
            assertRejected(connector.send(payload("x", 1)).unreliable(0).compress().submit());
            assertRejected(connector.send("x", "value").compress().unreliable(255).submit());

            var sentinel = connector.send(payload("end", 1)).submit();
            gate.release();
            awaitStage(blocking);
            assertEquals("block", awaitStage(receive.get()).header().name());
            var latest = awaitStage(receive.get());
            assertEquals("x", latest.header().name());
            assertEquals(
                    new ZLinkStreamWireProtocol.Unreliable(0, 0), latest.header().unreliable());
            assertEquals(881, latest.payload().length);
            var other = awaitStage(receive.get());
            assertEquals("other", other.header().name());
            assertEquals(
                    new ZLinkStreamWireProtocol.Unreliable(255, 0), other.header().unreliable());
            awaitStage(sentinel);
            var end = awaitStage(receive.get());
            assertEquals("end", end.header().name());
            assertNull(end.header().unreliable());
        } finally {
            gate.release();
            await(connector.close());
        }
    }

    @Test
    void outOfRangeChannelsAreRejectedWhenSettingTheModifier() throws Exception {
        var connector = ZLinkStreamConnectorFactory.create(ScriptedStreamTransport.options());
        try {
            var raw = connector.send(payload("x", 1));
            var typed = connector.send("x", "value");
            for (int channel : new int[] {-1, 256}) {
                assertEquals(
                        ZLinkStreamErrorCode.VALIDATION_FAILED,
                        assertThrows(ZLinkStreamException.class, () -> raw.unreliable(channel))
                                .errorCode());
                assertEquals(
                        ZLinkStreamErrorCode.VALIDATION_FAILED,
                        assertThrows(ZLinkStreamException.class, () -> typed.unreliable(channel))
                                .errorCode());
            }
        } finally {
            await(connector.close());
        }
    }

    private static <T> T awaitStage(CompletionStage<T> stage) throws Exception {
        return awaitCompletion(stage.toCompletableFuture());
    }

    private static void assertRejected(CompletionStage<Void> submit) {
        var exception =
                assertThrows(CompletionException.class, () -> submit.toCompletableFuture().join());
        assertEquals(
                ZLinkStreamErrorCode.VALIDATION_FAILED,
                ((ZLinkStreamException) exception.getCause()).errorCode());
    }

    private static ZLinkStreamEncodedPayload payload(String name, int size) {
        return new ZLinkStreamEncodedPayload(name, Message.from(new byte[size]), Map.of());
    }

    private static ZLinkStreamTransportConnection holdFirstWrite(
            ZLinkStreamTransportConnection transport, ScriptedStreamTransport.Gate gate) {
        return new ZLinkStreamTransportConnection() {
            private boolean first = true;

            @Override
            public CompletionStage<ZLinkStreamWireProtocol.Frame> readFrameAsync() {
                return transport.readFrameAsync();
            }

            @Override
            public CompletionStage<Void> writeAsync(byte[] frame) {
                if (first) {
                    first = false;
                    return gate.pause().thenCompose(ignored -> transport.writeAsync(frame));
                }
                return transport.writeAsync(frame);
            }

            @Override
            public boolean isOpen() {
                return transport.isOpen();
            }

            @Override
            public void close() {
                transport.close();
            }
        };
    }
}
