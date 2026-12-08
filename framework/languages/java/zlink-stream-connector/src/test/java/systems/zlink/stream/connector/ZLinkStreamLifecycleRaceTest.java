package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static systems.zlink.stream.connector.ConnectorTestAwait.awaitCompletion;

import org.junit.jupiter.api.Test;

import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executors;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

/** Spec 32 §6 and Java §10: connection admission is atomic and CLOSED is terminal. */
final class ZLinkStreamLifecycleRaceTest {
    @Test
    void concurrentConnectsShareOneTransportAttempt() throws Exception {
        var opening = new ScriptedStreamTransport.Gate();
        var opens = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        ScriptedStreamTransport.options(),
                        () -> {
                            opens.incrementAndGet();
                            var transport = new ScriptedStreamTransport(null);
                            return opening.pause().thenApply(ignored -> transport);
                        });

        try (var racer = Executors.newSingleThreadExecutor()) {
            try {
                var first = connector.connect().submit().thenApply(ignored -> connector.state());
                opening.awaitEntered();
                var second =
                        awaitCompletion(
                                racer.submit(
                                        () ->
                                                connector
                                                        .connect()
                                                        .submit()
                                                        .thenApply(ignored -> connector.state())));
                assertFalse(first.toCompletableFuture().isDone());
                assertFalse(second.toCompletableFuture().isDone());

                opening.release();
                assertEquals(1, opens.get(), "transport connect attempts");
                assertEquals(
                        ZLinkStreamConnectionState.CONNECTED,
                        awaitCompletion(first.toCompletableFuture()));
                assertEquals(
                        ZLinkStreamConnectionState.CONNECTED,
                        awaitCompletion(second.toCompletableFuture()));
                assertTrue(connector.isConnected());
            } finally {
                opening.release();
                awaitCompletion(connector.close().submit().toCompletableFuture());
            }
        }
    }

    @Test
    void receiveFailureRaceLeavesConnectorClosed() throws Exception {
        assertCloseWins(ScriptedStreamTransport::failRead, ZLinkStreamCloseReason.TRANSPORT_ERROR);
    }

    @Test
    void serverClosingRaceLeavesConnectorClosed() throws Exception {
        assertCloseWins(
                ScriptedStreamTransport::deliverServerDrain, ZLinkStreamCloseReason.SERVER_DRAIN);
    }

    private static void assertCloseWins(
            Consumer<ScriptedStreamTransport> endConnection, ZLinkStreamCloseReason reason)
            throws Exception {
        var ending = new ScriptedStreamTransport.Gate();
        var transport = new ScriptedStreamTransport(ending);
        var opens = new AtomicInteger();
        ZLinkStreamConnector connector =
                new DefaultZLinkStreamConnector(
                        ScriptedStreamTransport.options(),
                        () -> {
                            opens.incrementAndGet();
                            return CompletableFuture.completedFuture(transport);
                        });
        try (var racers = Executors.newFixedThreadPool(2)) {
            try {
                awaitCompletion(connector.connect().submit().toCompletableFuture());
                assertEquals(1, opens.get(), "transport connect attempts before failure");
                var disconnected = new CompletableFuture<ZLinkStreamDisconnected>();
                var disconnects = new AtomicInteger();
                connector.onDisconnected(
                        event -> {
                            disconnects.incrementAndGet();
                            disconnected.complete(event);
                            return CompletableFuture.completedFuture(null);
                        });

                var receiving = racers.submit(() -> endConnection.accept(transport));
                // The receive path has detached the transport. Its close must finish before
                // reconnectOrDisconnect can apply the reconnect policy.
                ending.awaitEntered();
                assertFalse(connector.isConnected());

                var closing = racers.submit(() -> connector.close().submit().toCompletableFuture());
                awaitCompletion(awaitCompletion(closing));
                assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());

                ending.release();
                awaitCompletion(receiving);
                assertEquals(reason, awaitCompletion(disconnected).closeReason());
                assertEquals(1, disconnects.get(), "disconnect callbacks");
                assertEquals(ZLinkStreamConnectionState.CLOSED, connector.state());
                assertFalse(connector.isConnected());
                assertEquals(Optional.of(reason), connector.closeReason());

                var failure =
                        assertThrows(
                                ExecutionException.class,
                                () ->
                                        awaitCompletion(
                                                connector
                                                        .connect()
                                                        .submit()
                                                        .toCompletableFuture()));
                assertEquals(
                        ZLinkStreamErrorCode.DISCONNECTED,
                        assertInstanceOf(ZLinkStreamException.class, failure.getCause())
                                .errorCode());
                assertEquals(1, opens.get(), "transport connect attempts");
            } finally {
                ending.release();
                awaitCompletion(connector.close().submit().toCompletableFuture());
            }
        }
    }
}
