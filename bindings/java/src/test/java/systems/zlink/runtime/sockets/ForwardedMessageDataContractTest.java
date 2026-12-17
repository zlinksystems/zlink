/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import org.junit.jupiter.api.Test;
import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;

class ForwardedMessageDataContractTest {
    @Test
    void forwardingDoesNotResolveThePayloadAddress() throws Exception {
        TestSupport.assumeNative();
        var cached = Message.class.getDeclaredField("cachedPayload");
        cached.setAccessible(true);
        try (var ctx = Zlink.createContext();
             var client = ctx.createDealerSocket();
             var server = ctx.createRouterSocket();
             var poller = Zlink.createPoller();
             var received = new Received();
             var input = new Message(1024)) {
            String endpoint = TestSupport.inprocEndpoint("forward-payload");
            server.bind(endpoint);
            client.connect(endpoint);
            poller.add(client, 1, PollEventFlags.POLLCOMPLETION);
            input.writeIntLe(0, 42);
            var request = client.request().message(input).timeout(Duration.ofSeconds(2))
                .submit().reply().toCompletableFuture();
            assertTrue(server.recv(received, RecvFlags.NONE));
            var forwarded = received.firstPart();
            assertEquals(1024, forwarded.size());
            assertNull(cached.get(forwarded), "size-only forwarding reads no payload address");
            received.reply().message(forwarded).submit();
            var events = new PollEvents(1);
            assertEquals(1, poller.wait(events, Duration.ofSeconds(2)));
            var replies = request.join();
            try {
                var reply = replies.getFirst();
                assertNull(cached.get(reply), "adoption reads no payload address");
                assertEquals(42, reply.readIntLe(0));
                var address = cached.get(reply);
                assertEquals(42, reply.readIntLe(0));
                assertSame(address, cached.get(reply));
            } finally {
                Message.closeAll(replies);
            }
        }
    }
}
