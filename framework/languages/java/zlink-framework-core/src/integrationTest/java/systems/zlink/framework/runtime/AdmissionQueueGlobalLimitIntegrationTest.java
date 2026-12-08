package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.monitoring.ZLinkPeerState;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationStore;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamError;
import systems.zlink.framework.testsupport.ZLinkStatusAwait;
import systems.zlink.stream.connector.ZLinkStreamConnector;
import systems.zlink.stream.connector.ZLinkStreamConnectorFactory;
import systems.zlink.stream.connector.ZLinkStreamConnectorOptions;
import systems.zlink.stream.connector.ZLinkStreamException;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.Executor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Two real nodes and the queue Instance Spot: with AdmissionGlobalLimit 1, three clients on two
 * nodes never run more than one authentication handler at a time and are all admitted
 * (Authentication Admission §3.5.3).
 */
final class AdmissionQueueGlobalLimitIntegrationTest {
    private static final String KEY = "AAECAwQFBgcICQoLDA0ODxAREhMUFRYXGBkaGxwdHh8";
    private static final AtomicInteger running = new AtomicInteger();
    private static final AtomicInteger peak = new AtomicInteger();
    private static final AtomicInteger completed = new AtomicInteger();

    private record Login(String user) {}

    @Test
    void globalLimitOneAdmitsThreeClientsOfTwoNodesOneAtATime() throws Exception {
        Zlink.version();
        running.set(0);
        peak.set(0);
        completed.set(0);
        String suffix = Long.toUnsignedString(System.nanoTime(), 36);
        var store = new ZLinkInMemoryLocationStore();
        var optionsA = nodeOptions(store, "queue-a-" + suffix, true);
        var optionsB = nodeOptions(store, "queue-b-" + suffix, false);

        try (ZLinkFrameworkRuntime nodeA =
                        RuntimeTestSupport.startFixedRidFramework(
                                optionsA, new ZLinkJavaBackendAdapterFactory());
                ZLinkFrameworkRuntime nodeB =
                        RuntimeTestSupport.startFixedRidFramework(
                                optionsB, new ZLinkJavaBackendAdapterFactory())) {
            awaitPeers(nodeA, "queue-b-" + suffix);
            awaitPeers(nodeB, "queue-a-" + suffix);
            List<ZLinkStreamConnector> connectors = new ArrayList<>();
            List<CompletableFuture<String>> replies = new ArrayList<>();
            for (var node : List.of(nodeA, nodeA, nodeB)) {
                var endpoint =
                        URI.create(
                                node.listenerStatus(
                                                ZLinkListenerKind.STREAM,
                                                node == nodeA ? "login-a" : "login-b")
                                        .endpoint());
                var connector =
                        ZLinkStreamConnectorFactory.create(
                                ZLinkStreamConnectorOptions.createDefault(endpoint));
                connectors.add(connector);
                connector.connect().submit().toCompletableFuture().get(10, TimeUnit.SECONDS);
            }

            // Start the first cold activations at distinct targets together. A losing target
            // must complete that operation as Unavailable; after the winner is Ready, the same
            // client can submit a new operation and be admitted through the current owner.
            var starting = new CountDownLatch(1);
            var firstA =
                    CompletableFuture.supplyAsync(
                                    () -> {
                                        await(starting);
                                        return login(connectors.get(0), 1);
                                    })
                            .thenCompose(future -> future);
            var firstB =
                    CompletableFuture.supplyAsync(
                                    () -> {
                                        await(starting);
                                        return login(connectors.get(2), 3);
                                    })
                            .thenCompose(future -> future);
            starting.countDown();
            replies.add(firstA);
            replies.add(login(connectors.get(1), 2));
            replies.add(firstB);

            List<Integer> retryClients = new ArrayList<>();
            int[] clientIndexes = {0, 1, 2};
            for (int index = 0; index < replies.size(); index++) {
                try {
                    assertEquals("ok", replies.get(index).get(100, TimeUnit.SECONDS));
                } catch (ExecutionException failure) {
                    Throwable cause = failure.getCause();
                    if (cause instanceof ZLinkStreamException streamFailure) {
                        cause = streamFailure.error().exception();
                    }
                    assertTrue(cause != null, "expected Unavailable terminal, got " + failure);
                    assertEquals(
                            "unavailable: Admission queue is unavailable.", cause.getMessage());
                    retryClients.add(clientIndexes[index]);
                }
            }
            // Only the target that lost Reserve ends its first activation; operations that joined
            // that activation get the same Unavailable (spot address messaging :418-431). Clients 0
            // and 1 reach node A, client 2 reaches node B.
            boolean losersOnNodeA = retryClients.stream().allMatch(client -> client < 2);
            boolean losersOnNodeB = retryClients.stream().allMatch(client -> client == 2);
            assertTrue(
                    losersOnNodeA || losersOnNodeB,
                    "Unavailable clients span both nodes: " + retryClients);
            for (int clientIndex : retryClients) {
                assertEquals(
                        "ok",
                        login(connectors.get(clientIndex), clientIndex + 1)
                                .get(100, TimeUnit.SECONDS));
            }
            assertEquals(3, completed.get());
            assertTrue(peak.get() <= 1, "handlers overlapped: peak=" + peak.get());
            for (var connector : connectors) {
                connector.close();
            }
        }
    }

    private static CompletableFuture<String> login(ZLinkStreamConnector connector, int client) {
        return connector
                .request(new Login("user-" + client))
                .timeout(Duration.ofSeconds(90))
                .submit(String.class)
                .toCompletableFuture();
    }

    private static void await(CountDownLatch latch) {
        try {
            latch.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new IllegalStateException(interrupted);
        }
    }

    private static DefaultZLinkFrameworkOptions nodeOptions(
            ZLinkInMemoryLocationStore store, String rid, boolean first) {
        var options = new DefaultZLinkFrameworkOptions();
        options.addLocationStore(store);
        options.addRelocationStore(new InMemoryRelocationStore());
        options.configureLocations().setPollingInterval(Duration.ofMillis(20));
        options.addRouteMesh("game")
                .listen("tcp://127.0.0.1:0")
                .setRoutingId(RoutingId.from(rid))
                .objects()
                .server();
        options.addStreamNode(first ? "login-a" : "login-b")
                .bind("tcp://127.0.0.1:0")
                .registerSession(first ? SessionA.class : SessionB.class)
                .authenticationPacketName("Login")
                .admissionQueueEnabled(true)
                .admissionQueueKey(KEY)
                .admissionGlobalLimit(1);
        return options;
    }

    private static void awaitPeers(ZLinkFrameworkRuntime runtime, String peerRid) throws Exception {
        RoutingId rid = RoutingId.from(peerRid);
        var ready =
                ZLinkStatusAwait.matching(
                        runtime.routeMeshRuntime().observe("game", 1),
                        snapshot ->
                                snapshot.peers().stream()
                                        .anyMatch(
                                                peer ->
                                                        peer.nodeRid().equals(rid)
                                                                && peer.state()
                                                                        == ZLinkPeerState.READY));
        try {
            ready.get(10, TimeUnit.SECONDS);
        } finally {
            ready.cancel(false);
        }
    }

    private abstract static class BaseSession implements ZLinkSession {
        private final ZLinkSessionContext context;

        BaseSession(ZLinkSessionContext context) {
            this.context = context;
        }

        @Override
        public ZLinkSessionContext context() {
            return context;
        }

        @Override
        public CompletionStage<Void> onConnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDisconnected() {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onError(ZLinkStreamError error) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public CompletionStage<Void> onDispatch(
                ZLinkSessionDispatchContext dispatch, ZLinkMessage message) {
            int now = running.incrementAndGet();
            peak.accumulateAndGet(now, Math::max);
            Executor later = CompletableFuture.delayedExecutor(400, TimeUnit.MILLISECONDS);
            return CompletableFuture.runAsync(() -> {}, later)
                    .thenCompose(
                            ignored -> {
                                running.decrementAndGet();
                                completed.incrementAndGet();
                                return context().client().reply("ok").submit();
                            });
        }
    }

    public static final class SessionA extends BaseSession {
        public SessionA(ZLinkSessionContext context) {
            super(context);
        }
    }

    public static final class SessionB extends BaseSession {
        public SessionB(ZLinkSessionContext context) {
            super(context);
        }
    }
}
