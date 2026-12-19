/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.testkit;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.TimeUnit;

final class FakeRouterSocketRecvTest {
    @Test
    void dispatchRouteMeshSpotRequestDeliversThroughRecvAndRecordsReply() throws Exception {
        FakeZLinkBackendAdapterFactory factory = new FakeZLinkBackendAdapterFactory();
        ZLinkBackendRouterSocket router = factory.createChannelAdapter(null).createRouterSocket(null);
        try (Received target = new Received()) {
            assertFalse(router.recv(target, ZLinkBackendRecvMode.DONT_WAIT));

            RoutingId source = RoutingId.from("peer-1");
            try (Message part = Message.from("spot-req")) {
                factory.dispatchRouteMeshSpotRequest(source, "room", List.of(part), 7L);
            }
            assertTrue(router.waitForReadable(Duration.ofSeconds(2)));
            assertTrue(router.recv(target, ZLinkBackendRecvMode.BLOCK));
            assertEquals(source, target.getRoutingId().orElseThrow());
            assertTrue(target.replyToken().isPresent());
            assertEquals("spot-req", target.singlePartOrThrow().toUtf8String());
            try (Message reply = Message.from("spot-ack")) {
                target.reply().message(reply).submit();
            }
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            String expected = "router.reply." + source + ".spot-ack";
            while (!factory.calls().contains(expected) && System.nanoTime() < deadline) {
                Thread.sleep(5);
            }
            assertTrue(
                    factory.calls().contains(expected),
                    "expected recorded reply " + expected + " in " + factory.calls());
            long before = factory.dealerPumpLoops();
            Thread.sleep(1000);
            long idleLoops = factory.dealerPumpLoops() - before;
            System.out.println("DEALER_PUMP_IDLE_LOOPS_1S=" + idleLoops);
            assertTrue(
                    idleLoops <= 120,
                    "idle dealer pump must not spin faster than 10ms interval, got " + idleLoops);
        } finally {
            router.close();
        }
    }
}
