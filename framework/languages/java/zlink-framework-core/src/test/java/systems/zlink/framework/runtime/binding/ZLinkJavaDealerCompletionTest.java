/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;

@Timeout(30)
final class ZLinkJavaDealerCompletionTest {
    @Test
    void admissionResumesWithoutAnInboundMessage() throws Exception {
        try (var context = Zlink.createContext()) {
            context.options().autoHwmEnabled(false);
            try (var peer = context.createDealerSocket();
                    var dealer = context.createDealerSocket();
                    var owner = ZLinkJavaSocketReceivePoller.wakeableWithConnections(dealer)) {
                dealer.options().sendHwm(512L);
                peer.options().recvHwm(512L);
                peer.options().recvTimeout(Duration.ofSeconds(5));
                String endpoint = "inproc://dealer-admission-" + System.nanoTime();
                peer.bind(endpoint);
                dealer.connect(endpoint);
                owner.ensureRegistered();

                // The peer frees send space but never sends a message back to the Dealer.
                for (boolean readable : new boolean[] {true, false}) {
                    owner.setReadableEnabled(readable);
                    CompletableFuture<Void> pending = null;
                    int submitted = 0;
                    while (submitted < 1000) {
                        try (var message = new Message(256)) {
                            message.writeIntLe(0, submitted++);
                            pending =
                                    dealer.send()
                                            .message(message)
                                            .submit()
                                            .admitted()
                                            .toCompletableFuture();
                        }
                        if (!pending.isDone()) break;
                        pending.join();
                    }
                    assertTrue(submitted < 1000, "expected a pending admission");
                    for (int sequence = 0; sequence < submitted; sequence++) {
                        try (var received = new Received()) {
                            assertTrue(peer.recv(received, RecvFlags.NONE));
                            assertEquals(sequence, received.firstPart().readIntLe(0));
                        }
                        if (!pending.isDone()) {
                            owner.waitForOwnerReady(Duration.ofSeconds(1));
                        }
                    }
                    pending.get(5, TimeUnit.SECONDS);
                }
            }
        }
    }
}
