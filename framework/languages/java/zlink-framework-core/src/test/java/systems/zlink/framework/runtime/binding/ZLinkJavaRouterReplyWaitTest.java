/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.api.Timeout;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.MonitorEventType;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.SocketMonitor;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReplyToken;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterRoute;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** What a Server socket offers the owner of its waiting replies. */
@Timeout(60)
final class ZLinkJavaRouterReplyWaitTest {
    private static final Duration LONG = Duration.ofSeconds(50);
    private static final Duration ARRIVAL = Duration.ofSeconds(5);

    @Test
    void wakeEndsALongPollAndIsConsumed() throws Exception {
        try (var context = Zlink.createContext()) {
            var router = server(context, "wake");
            try {
                var polling = CompletableFuture.supplyAsync(() -> router.waitForReadable(LONG));
                router.wakeReceiveOwner();
                assertFalse(polling.get(5, TimeUnit.SECONDS));

                long start = System.nanoTime();
                assertFalse(router.waitForReadable(Duration.ofMillis(200)));
                assertTrue(System.nanoTime() - start >= TimeUnit.MILLISECONDS.toNanos(190));
            } finally {
                router.close();
            }
        }
    }

    @Test
    void aRecordStaysUnreadWhileReceiveIsDisabled() {
        try (var context = Zlink.createContext();
                DealerSocket dealer = context.createDealerSocket();
                var received = new Received()) {
            // Without a monitor only a record ends the poll.
            var router = new ZLinkJavaRouterSocket(context.createRouterSocket());
            router.bind("inproc://reply-wait-disabled");
            try {
                router.setReadableEnabled(false);
                dealer.connect("inproc://reply-wait-disabled");
                try (var record = Message.from("record")) {
                    dealer.send().message(record).submit().admitted().toCompletableFuture().join();
                }
                assertFalse(router.waitForReadable(Duration.ofMillis(100)));

                router.setReadableEnabled(true);
                assertTrue(router.waitForReadable(ARRIVAL));
                assertTrue(router.recv(received, ZLinkBackendRecvMode.DONT_WAIT));
            } finally {
                router.close();
            }
        }
    }

    /** A Client that does not read, and then does. */
    @Test
    void sendSpaceIsReportedWhenARefusedReplyMayGoOut() throws Exception {
        int requests = 48;
        RoutingId client = RoutingId.from("client");
        var closed = new AtomicBoolean();
        try (var context = Zlink.createContext();
                var clientContext = Zlink.createContext()) {
            context.options().autoHwmEnabled(false);
            clientContext.options().autoHwmEnabled(false);
            var serverSocket = context.createRouterSocket();
            serverSocket.options().sendHwm(64 * 1024);
            serverSocket.options().sendBuffer(64 * 1024);
            serverSocket.options().linger(Duration.ZERO);
            var router = new ZLinkJavaRouterSocket(serverSocket);
            router.setSendTimeout(Duration.ZERO);
            Thread reader = null;
            DealerSocket dealer = clientContext.createDealerSocket();
            Poller poller = Zlink.createPoller();
            try {
                router.bind("tcp://127.0.0.1:0");
                dealer.setRoutingId(client);
                dealer.options().recvHwm(64 * 1024);
                dealer.options().recvBuffer(64 * 1024);
                dealer.options().linger(Duration.ZERO);
                poller.add(dealer, 1L, PollEventFlags.POLLCOMPLETION);
                // A request that the Client has not admitted yet needs its poller, which rests.
                try (SocketMonitor monitor =
                        dealer.monitorOpen(MonitorEventType.CONNECTION_READY)) {
                    dealer.connect(router.lastEndpoint());
                    long connected = System.nanoTime() + ARRIVAL.toNanos();
                    while (monitor.recv(RecvFlags.DONT_WAIT) == null) {
                        assertTrue(System.nanoTime() - connected < 0L, "no connection");
                        Thread.sleep(1);
                    }
                }
                for (int index = 0; index < requests; index++) {
                    try (var request = Message.from("request")) {
                        dealer.request().message(request).timeout(LONG).submit();
                    }
                }
                List<ReplyToken> tokens = new ArrayList<>();
                long generation = 0L;
                long allArrived = System.nanoTime() + ARRIVAL.toNanos();
                while (tokens.size() < requests) {
                    assertTrue(System.nanoTime() - allArrived < 0L, "a request did not arrive");
                    // Send space also ends the poll.
                    router.waitForReadable(ARRIVAL);
                    try (var received = new Received()) {
                        while (router.recv(received, ZLinkBackendRecvMode.DONT_WAIT)) {
                            tokens.add(received.replyToken().orElseThrow());
                            generation = received.routeGeneration();
                        }
                    }
                }
                assertEquals(List.of(new RouterRoute(client, generation)), router.routes());
                router.setReadableEnabled(false);

                Message refused = null;
                int sent = 0;
                while (refused == null) {
                    var reply = Message.from(new byte[256 * 1024]);
                    try {
                        router.reply(client, tokens.get(sent), reply);
                        sent++;
                    } catch (ZlinkSubmitException noSpace) {
                        assertEquals(SubmitResult.BACKPRESSURED, noSpace.getResult());
                        refused = reply;
                    }
                }

                reader =
                        Thread.ofPlatform()
                                .daemon()
                                .start(
                                        () -> {
                                            var events = new PollEvents(1);
                                            while (!closed.get()) {
                                                poller.wait(events, Duration.ofMillis(20));
                                            }
                                        });
                long end = System.nanoTime() + ARRIVAL.toNanos();
                do {
                    assertTrue(System.nanoTime() - end < 0L, "send space was not reported");
                    router.waitForReadable(ARRIVAL);
                } while (!router.sendReady());

                router.setSendReadyEnabled(false);
                router.waitForReadable(Duration.ofMillis(50));
                assertFalse(router.sendReady());
                // The signal belongs to the whole socket, so one more refusal is possible.
                boolean accepted = false;
                while (!accepted) {
                    try {
                        router.reply(client, tokens.get(sent), refused);
                        accepted = true;
                    } catch (ZlinkSubmitException noSpace) {
                        assertEquals(SubmitResult.BACKPRESSURED, noSpace.getResult());
                        assertTrue(System.nanoTime() - end < 0L, "the reply was not taken");
                    }
                }
            } finally {
                closed.set(true);
                if (reader != null) reader.join();
                poller.close();
                dealer.close();
                router.close();
            }
        }
    }

    private static ZLinkJavaRouterSocket server(
            systems.zlink.contracts.core.Context context, String name) {
        var router = new ZLinkJavaRouterSocket(context.createRouterSocket());
        router.enableClientServerMonitor();
        router.bind("inproc://reply-wait-" + name);
        return router;
    }
}
