/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.function.Consumer;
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
    void forwardingPreservesPayloadSizeAndValue() {
        forward(request -> {}, reply -> {});
    }

    static void forward(Consumer<Message> onRequest, Consumer<Message> onReply) {
        TestSupport.assumeNative();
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
            onRequest.accept(forwarded);
            received.reply().message(forwarded).submit();
            var events = new PollEvents(1);
            assertEquals(1, poller.wait(events, Duration.ofSeconds(2)));
            var replies = request.join();
            try {
                var reply = replies.getFirst();
                onReply.accept(reply);
                assertEquals(1024, reply.size());
                assertEquals(42, reply.readIntLe(0));
            } finally {
                Message.closeAll(replies);
            }
        }
    }
}
