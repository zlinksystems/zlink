/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.perf.multi;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.concurrent.Executors;
import java.util.concurrent.locks.LockSupport;
import java.util.concurrent.atomic.AtomicBoolean;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.perf.PerfSocketPollSet;
import systems.zlink.perf.PerfUtil;

class PerfMultiDrainFenceTest {
    private static final int SIZE = 64;
    private static final long DELAY_AT_NS = Duration.ofMillis(800).toNanos();

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void reqrepWaitsForTheActiveReceiveBoundary(boolean delay) throws Exception {
        runCase(true, delay);
    }

    private static void runCase(boolean requestReply, boolean delay) throws Exception {
        String pattern = requestReply ? "DEALER_ROUTER_REQREP" : "DEALER_ROUTER_SENDSEND";
        var config = PerfUtil.parseMultiArgs(new String[] {
            "--multi-client", pattern, "inproc", Integer.toString(SIZE),
            "--clients", "2", "--duration", "1", "--endpoint", "inproc://drain-fence"
        });
        try (var context = Zlink.createContext();
             var server = context.createRouterSocket();
             var first = context.createDealerSocket();
             var second = context.createDealerSocket();
             var executor = Executors.newSingleThreadExecutor()) {
            server.options().recvHwm(1_000_000);
            server.options().sendHwm(1_000_000);
            server.bind(config.endpoint());
            var routes = Map.of(RoutingId.from("first"), new Observation(),
                RoutingId.from("second"), new Observation());
            first.setRoutingId(RoutingId.from("first"));
            second.setRoutingId(RoutingId.from("second"));
            for (var client : List.of(first, second)) {
                client.options().sendHwm(1_000_000);
                client.options().recvHwm(1_000_000);
                client.connect(config.endpoint());
            }

            var stop = new AtomicBoolean();
            var result = executor.submit(() -> observe(server, routes, stop, delay));
            try {
                PerfMultiSocketReqRep.runClients(List.of(first, second), config, false,
                    new PerfUtil.Metrics(config),
                    (client, routed, payload, timeout, outstanding, completion) -> {
                        int phase = PerfUtil.headerPhase(payload, SIZE);
                        var submission = PerfMultiSocketReqRep.submit(client, routed, payload,
                            timeout, outstanding, completion);
                        if (phase == PerfUtil.PHASE_ACTIVE) {
                            LockSupport.parkNanos(Duration.ofMillis(1).toNanos());
                        }
                        return submission;
                    });
            } finally {
                stop.set(true);
            }
            assertEquals(delay, result.get(), "receive delay was injected");
            long pacedStart = routes.values().stream().filter(route -> route.firstPaced != 0)
                .mapToLong(route -> route.firstPaced).min().orElseThrow();
            for (var entry : routes.entrySet()) {
                var route = entry.getValue();
                System.out.printf("%s delay=%s route=%s paced=%s lateActive=%s fences=%d%n",
                    pattern, delay, entry.getKey(), route.firstPaced != 0,
                    route.lastActive > pacedStart, route.fences);
            }
            for (var route : routes.values()) {
                assertTrue(route.firstPaced != 0, "paced requests reached each client route");
                assertTrue(route.lastActive <= pacedStart,
                    "server received active traffic after the first paced submit");
                assertEquals(1, route.fences);
                assertTrue(route.fenceReply <= pacedStart, "paced started before the fence echo");

            }
        }
    }

    private static boolean observe(RouterSocket server, Map<RoutingId, Observation> routes,
                                   AtomicBoolean stop, boolean injectDelay) throws Exception {
        long firstActive = 0;
        boolean delayed = false;
        try (var received = new Received();
             var poller = PerfSocketPollSet.fromSockets(List.of(server), PollEventFlags.POLLIN)) {
            while (!stop.get()) {
                if (injectDelay && !delayed && firstActive != 0
                    && System.nanoTime() >= firstActive + DELAY_AT_NS) {
                    delayed = true;
                    Thread.sleep(900);
                }
                if (!server.recv(received, RecvFlags.DONT_WAIT)) {
                    poller.poll(10);
                    continue;
                }
                var route = routes.get(received.getRoutingId().orElseThrow());
                assertNotNull(route);
                var parts = received.parts();
                var payload = PerfUtil.measurementPayload(parts);
                assertNotNull(payload);
                long now = System.nanoTime();
                int phase = PerfUtil.headerPhase(payload, SIZE);
                if (phase == PerfUtil.PHASE_ACTIVE) {
                    if (firstActive == 0) {
                        firstActive = now;
                    }
                    route.lastActive = now;
                } else if (phase == PerfUtil.PHASE_LATENCY && route.firstPaced == 0) {
                    route.firstPaced = PerfUtil.decodeHeader(payload, SIZE, now).sentTsNanos();
                } else if (phase == PerfUtil.PHASE_DRAIN_FENCE) {
                    route.fences++;
                    route.fenceReply = now;
                }
                var reply = received.reply().message(payload);
                if (parts.size() == 2) {
                    reply.message(parts.get(1));
                }
                reply.submit();
            }
        }
        return delayed;
    }

    private static final class Observation {
        private long lastActive;
        private long firstPaced;
        private long fenceReply;
        private int fences;
    }
}
