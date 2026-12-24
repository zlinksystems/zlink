package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.binding.spot.MeshPeerState;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.logging.Handler;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

final class ZLinkJavaRawMeshNodeProbeTest {
    @Test
    void normalPeerConnectionsAndMessagesProduceNoProtocolError() throws Exception {
        try (var fixture = new Fixture()) {
            var received = new CompletableFuture<String>();
            fixture.target.startDispatch(
                    (ZLinkMeshDispatchRecord record) -> {
                        try (record) {
                            received.complete(record.parts().getLast().toUtf8String());
                        }
                    });
            fixture.connectAndAwait();
            try (var packet = Message.from("ProbeCheck");
                    var payload = Message.from("hello")) {
                fixture.caller
                        .sendNode(
                                fixture.target.routingId(),
                                MetadataFrame.getDefaultInstance(),
                                List.of(packet, payload))
                        .toCompletableFuture()
                        .get(30, TimeUnit.SECONDS);
            }
            assertEquals("hello", received.get(30, TimeUnit.SECONDS));
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(List.of(), List.copyOf(fixture.protocolErrors));
        }
    }

    @Test
    void nonProbeInvalidFramesAreStillRejected() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.connectAndAwait();
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(0, fixture.protocolErrors.size());

            // 1-byte single-part record is not a probe.
            fixture.sendRaw(fixture.caller, fixture.target.routingId(), List.of(new byte[] {1}));
            fixture.awaitProtocolErrorCount(1);

            // Two 0-byte parts are not a probe.
            fixture.sendRaw(
                    fixture.caller, fixture.target.routingId(), List.of(new byte[0], new byte[0]));
            fixture.awaitProtocolErrorCount(2);

            // The probe precedes admission; an admitted peer may not send an empty record.
            fixture.sendRaw(fixture.caller, fixture.target.routingId(), List.of(new byte[0]));
            fixture.awaitProtocolErrorCount(3);

            // A 0-byte single-part record with a request sequence is not a probe.
            var request =
                    fixture.caller
                            .port
                            .request(
                                    fixture.caller.router,
                                    fixture.target.routingId(),
                                    List.of(new byte[0]),
                                    Duration.ofMillis(100),
                                    null)
                            .toCompletableFuture();
            fixture.awaitProtocolErrorCount(4);
            request.completeExceptionally(new java.util.concurrent.CancellationException());
        }
    }

    private static final class Fixture implements AutoCloseable {
        final Context context = Zlink.createContext();
        final ZLinkJavaRawMeshNode caller = node(context, "probe-test-caller-" + System.nanoTime());
        final ZLinkJavaRawMeshNode middle = node(context, "probe-test-middle-" + System.nanoTime());
        final ZLinkJavaRawMeshNode target = node(context, "probe-test-target-" + System.nanoTime());
        final LinkedBlockingQueue<String> protocolErrors = new LinkedBlockingQueue<>();
        final Logger logger = Logger.getLogger(ZLinkJavaRawMeshNode.class.getName());
        final Handler handler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        var message = record.getMessage();
                        if (message == null || !message.startsWith("ProtocolError:")) return;
                        var params = record.getParameters();
                        if (params == null || params.length == 0) return;
                        var source = params[0];
                        if (caller.routingId().equals(source)
                                || middle.routingId().equals(source)
                                || target.routingId().equals(source)) {
                            protocolErrors.add(message + " from=" + source);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };

        Fixture() {
            caller.start();
            middle.start();
            target.start();
            ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(handler);
        }

        void connectAndAwait() throws InterruptedException {
            caller.connectPeer(middle.status().localEndpoint(), middle.routingId());
            middle.connectPeer(target.status().localEndpoint(), target.routingId());
            caller.connectPeer(target.status().localEndpoint(), target.routingId());
            await(
                    () ->
                            admitted(caller, middle)
                                    && admitted(middle, caller)
                                    && admitted(middle, target)
                                    && admitted(target, middle)
                                    && admitted(caller, target)
                                    && admitted(target, caller));
        }

        void sendRaw(ZLinkJavaRawMeshNode sender, RoutingId destination, List<byte[]> frames)
                throws Exception {
            sender.port
                    .send(sender.router, destination, frames)
                    .toCompletableFuture()
                    .get(30, TimeUnit.SECONDS);
        }

        void awaitProtocolErrorCount(int expected) throws InterruptedException {
            await(
                    () -> {
                        ZLinkTelemetryTestFence.awaitIdle();
                        return protocolErrors.size() >= expected;
                    });
            ZLinkTelemetryTestFence.awaitIdle();
            assertEquals(expected, protocolErrors.size(), () -> "errors=" + protocolErrors);
            assertTrue(
                    protocolErrors.stream()
                            .allMatch(
                                    line ->
                                            line.startsWith(
                                                    "ProtocolError: rejected service record")));
        }

        @Override
        public void close() {
            logger.removeHandler(handler);
            caller.close();
            middle.close();
            target.close();
            context.close();
        }
    }

    private static ZLinkJavaRawMeshNode node(Context context, String name) {
        var node = new ZLinkJavaRawMeshNode(context, "probe-mesh");
        node.setRoutingId(RoutingId.from(name));
        node.setBind("inproc://" + name);
        return node;
    }

    private static boolean admitted(ZLinkJavaRawMeshNode from, ZLinkJavaRawMeshNode peer) {
        return from.peers().stream()
                .anyMatch(
                        value ->
                                value.routingId().equals(peer.routingId())
                                        && value.state() == MeshPeerState.ADMITTED);
    }

    private static void await(BooleanSupplier condition) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(30);
        while (!condition.getAsBoolean()) {
            if (System.nanoTime() >= deadline) {
                throw new AssertionError("condition not reached before deadline");
            }
            Thread.sleep(1);
        }
    }
}
