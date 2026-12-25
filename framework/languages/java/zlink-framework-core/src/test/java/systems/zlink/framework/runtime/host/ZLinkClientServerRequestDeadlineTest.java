/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import java.time.Duration;
import java.time.Instant;

/** The deadline that a ClientServer Client writes on the wire. */
@Timeout(60)
final class ZLinkClientServerRequestDeadlineTest {
    public record Ping(String value) {}

    public record Pong(String value) {}

    @Test
    void aRequestCarriesTheEndOfItsOwnTimeoutAndASendCarriesNone() {
        try (var context = Zlink.createContext();
                var router = context.createRouterSocket();
                var received = new Received()) {
            router.options().recvTimeout(Duration.ofSeconds(10));
            router.options().linger(Duration.ZERO);
            router.bind("tcp://127.0.0.1:*");
            var options = new DefaultZLinkFrameworkOptions();
            options.addClientServerChannel("orders")
                    .client()
                    .connect(router.options().lastEndpoint());
            try (var host =
                    ZLinkFrameworkRuntime.startHost(
                            options, new ZLinkJavaBackendAdapterFactory(), type -> null, null)) {
                assertDeadlineAfter(host, router, received, Duration.ofSeconds(20));
                assertDeadlineAfter(host, router, received, Duration.ofSeconds(5));

                host.client().sendToChannel("orders", new Ping("send")).submit();
                assertTrue(router.recv(received, RecvFlags.NONE));
                var send = ZLinkChannelEnvelope.decodeRecord(received.parts(), false).header();
                assertEquals(ZLinkChannelEnvelope.KIND_COMMAND, send.kind());
                assertNull(send.deadline());
            }
        }
    }

    private static void assertDeadlineAfter(
            ZLinkFrameworkRuntime host,
            systems.zlink.contracts.sockets.RouterSocket router,
            Received received,
            Duration timeout) {
        Instant before = Instant.now().minusMillis(1);
        var request =
                host.client()
                        .requestToChannel("orders", new Ping("request"))
                        .timeout(timeout)
                        .submit(Pong.class)
                        .toCompletableFuture();
        assertTrue(router.recv(received, RecvFlags.NONE));
        Instant after = Instant.now();
        var header = ZLinkChannelEnvelope.decodeRecord(received.parts(), false).header();

        assertNotNull(header.deadline());
        assertTrue(header.deadline().endsWith("Z"), header.deadline());
        Instant deadline = Instant.parse(header.deadline());
        assertFalse(deadline.isBefore(before.plus(timeout)), header.deadline());
        assertFalse(deadline.isAfter(after.plus(timeout)), header.deadline());
        request.cancel(false);
    }
}
