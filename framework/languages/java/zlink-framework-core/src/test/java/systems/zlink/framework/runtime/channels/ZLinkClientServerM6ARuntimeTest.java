package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertNotEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.locations.ZLinkLiveLocationRows;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;
import systems.zlink.framework.testsupport.ZLinkTestRepeat;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

final class ZLinkClientServerM6ARuntimeTest {
    @Test
    void closeWaitsForTheReceiveOwnerAndTheOwnerClosesTheDealer() throws Exception {
        for (int round = 0; round < ZLinkTestRepeat.count(50); round++) {
            WaitingDealer dealer = new WaitingDealer();
            ZLinkClientServerClientRuntime client =
                    new ZLinkClientServerClientRuntime(
                            "orders",
                            dealer,
                            () -> {},
                            (ignoredChannel, ignoredFailure) -> {},
                            System::nanoTime);
            dealer.awaitWaits(1);

            client.close();

            assertEquals(1, dealer.closes.get());
            assertEquals(0, dealer.closedWhileWaiting.get());
            assertNotEquals(Thread.currentThread(), dealer.closedBy);
        }
    }

    @Test
    void closeFromTheReceiveOwnerItselfClosesTheDealerAfterTheWaitReturns() throws Exception {
        WaitingDealer dealer = new WaitingDealer();
        final ZLinkClientServerClientRuntime[] holder = new ZLinkClientServerClientRuntime[1];
        // A completion dispatched inside the poller wait closes its own client runtime.
        dealer.duringWait =
                () -> {
                    if (holder[0] != null) {
                        holder[0].close();
                    }
                };
        holder[0] =
                new ZLinkClientServerClientRuntime(
                        "orders",
                        dealer,
                        () -> {},
                        (ignoredChannel, ignoredFailure) -> {},
                        System::nanoTime);

        assertTrue(dealer.closed.await(10, TimeUnit.SECONDS));
        assertEquals(1, dealer.closes.get());
        assertEquals(0, dealer.closedWhileWaiting.get());
    }

    @Test
    void receiveOwnerReportsAWaitFailureAndKeepsReceiving() throws Exception {
        WaitingDealer dealer = new WaitingDealer();
        var failure = new IllegalStateException("wait failed");
        dealer.waitFailure = failure;
        var reported = new CopyOnWriteArrayList<Throwable>();
        ZLinkClientServerClientRuntime client =
                new ZLinkClientServerClientRuntime(
                        "orders",
                        dealer,
                        () -> {},
                        (channel, error) -> {
                            assertEquals("orders", channel);
                            reported.add(error);
                        },
                        System::nanoTime);

        dealer.awaitWaits(2);
        client.close();

        assertEquals(List.of(failure), reported);
        assertEquals(1, dealer.closes.get());
    }

    @Test
    void stopWaitsForAdmittedPublicationBeforeRemovingDescriptor() throws Exception {
        BlockingUpdateStore store = new BlockingUpdateStore();
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var infrastructure = Executors.newVirtualThreadPerTaskExecutor();
        ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        store,
                        ZLinkLiveLocationRows.create(
                                ZLinkRegisteredLocationStores.fromUnified(store),
                                new systems.zlink.framework.locations.ZLinkLocationOptions()),
                        () -> new ZLinkLocationOwnerToken("owner", 1),
                        sockets,
                        scheduler,
                        infrastructure,
                        Duration.ofHours(1),
                        100);
        ZLinkChannelRuntime.AutoConnectSurface server =
                new ZLinkChannelRuntime.AutoConnectSurface(
                        ZLinkAutoConnectType.CLIENT_SERVER,
                        "orders",
                        ZLinkLocationRole.ROUTER,
                        RoutingId.from("server"),
                        "tcp://127.0.0.1:7010",
                        100,
                        null,
                        List.of());

        try {
            CompletionStage<Void> started = runtime.start(List.of(server));
            store.updateAdmitted.get(1, TimeUnit.SECONDS);
            assertTrue(store.hasCapturedUpdate());

            CompletionStage<Void> stopped = runtime.stop();
            assertFalse(stopped.toCompletableFuture().isDone());
            assertEquals(List.of(), store.operations());

            store.releaseUpdate();
            started.toCompletableFuture().get(1, TimeUnit.SECONDS);
            stopped.toCompletableFuture().get(1, TimeUnit.SECONDS);

            assertEquals(List.of("update", "remove"), store.operations());
            assertNull(store.current());
        } finally {
            runtime.close();
            scheduler.shutdownNow();
            infrastructure.shutdownNow();
        }
    }

    @Test
    void markDrainingWaitsForInFlightServingPublicationSoServingNeverOverwritesDraining()
            throws Exception {
        BlockingUpdateStore store = new BlockingUpdateStore();
        ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry();
        var scheduler = Executors.newSingleThreadScheduledExecutor();
        var infrastructure = Executors.newCachedThreadPool();
        ZLinkClientServerLocationRuntime runtime =
                new ZLinkClientServerLocationRuntime(
                        store,
                        ZLinkLiveLocationRows.create(
                                ZLinkRegisteredLocationStores.fromUnified(store),
                                new systems.zlink.framework.locations.ZLinkLocationOptions()),
                        () -> new ZLinkLocationOwnerToken("owner", 1),
                        sockets,
                        scheduler,
                        infrastructure,
                        Duration.ofHours(1),
                        100);
        ZLinkChannelRuntime.AutoConnectSurface server =
                new ZLinkChannelRuntime.AutoConnectSurface(
                        ZLinkAutoConnectType.CLIENT_SERVER,
                        "orders",
                        ZLinkLocationRole.ROUTER,
                        RoutingId.from("server"),
                        "tcp://127.0.0.1:7011",
                        100,
                        null,
                        List.of());

        try {
            CompletionStage<Void> started = runtime.start(List.of(server));
            store.updateAdmitted.get(1, TimeUnit.SECONDS);
            assertEquals(ZLinkFrameworkRuntimeState.SERVING, store.captured.state());

            CompletionStage<Void> draining = runtime.markDraining();
            assertFalse(
                    draining.toCompletableFuture().isDone(),
                    "markDraining must wait for in-flight SERVING publication before writing DRAINING");
            assertEquals(List.of(), store.operations());

            store.releaseUpdate();
            started.toCompletableFuture().get(1, TimeUnit.SECONDS);
            draining.toCompletableFuture().get(1, TimeUnit.SECONDS);

            assertEquals(
                    List.of("update:SERVING", "update:DRAINING"),
                    store.stateOperations(),
                    "DRAINING must commit after in-flight SERVING so SERVING never overwrites DRAINING");
            assertEquals(ZLinkFrameworkRuntimeState.DRAINING, store.current().state());
        } finally {
            runtime.close();
            scheduler.shutdownNow();
            infrastructure.shutdownNow();
        }
    }

    private static final class BlockingUpdateStore extends ZLinkLocationStoreTestAdapter {
        private final CompletableFuture<Void> updateAdmitted = new CompletableFuture<>();
        private final CompletableFuture<ZLinkLocationWriteResult> update =
                new CompletableFuture<>();
        private final List<String> operations = new ArrayList<>();
        private final List<String> stateOperations = new ArrayList<>();
        private ZLinkClientServerServerDescriptor captured;
        private ZLinkClientServerServerDescriptor current;
        private boolean releasedFirst;

        @Override
        public synchronized CompletionStage<ZLinkLocationWriteResult> updateClientServer(
                ZLinkClientServerServerDescriptor descriptor, ZLinkLocationWriteIntent intent) {
            if (!releasedFirst && captured == null) {
                captured = descriptor;
                updateAdmitted.complete(null);
                return update;
            }
            current = descriptor;
            operations.add("update");
            stateOperations.add("update:" + descriptor.state());
            return CompletableFuture.completedFuture(
                    ZLinkLocationWriteResult.stored(descriptor.leaseGeneration(), Instant.now()));
        }

        synchronized boolean hasCapturedUpdate() {
            return captured != null;
        }

        synchronized void releaseUpdate() {
            releasedFirst = true;
            current = captured;
            operations.add("update");
            stateOperations.add("update:" + captured.state());
            update.complete(
                    ZLinkLocationWriteResult.stored(captured.leaseGeneration(), Instant.now()));
        }

        @Override
        public synchronized CompletionStage<ZLinkLocationWriteStatus> removeClientServer(
                ZLinkClientServerServerDescriptorKey key, ZLinkLocationOwnerToken owner) {
            current = null;
            operations.add("remove");
            return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
        }

        @Override
        public CompletionStage<ZLinkLocationPage<ZLinkClientServerServerDescriptor>>
                listClientServers(String channelName, ZLinkPageRequest page) {
            return CompletableFuture.completedFuture(new ZLinkLocationPage<>(List.of(), null));
        }

        synchronized List<String> operations() {
            return List.copyOf(operations);
        }

        synchronized List<String> stateOperations() {
            return List.copyOf(stateOperations);
        }

        synchronized ZLinkClientServerServerDescriptor current() {
            return current;
        }
    }

    /** A DEALER whose poller wait blocks for its timeout and records a close during a wait. */
    private static final class WaitingDealer implements ZLinkBackendDealerSocket {
        private final AtomicInteger waits = new AtomicInteger();
        private final AtomicInteger closes = new AtomicInteger();
        private final AtomicInteger closedWhileWaiting = new AtomicInteger();
        private final CountDownLatch closed = new CountDownLatch(1);
        private final CountDownLatch wake = new CountDownLatch(1);
        private volatile boolean waiting;
        private volatile Thread closedBy;
        private volatile RuntimeException waitFailure;
        private volatile Runnable duringWait;

        void awaitWaits(int count) throws InterruptedException {
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(10);
            while (waits.get() < count) {
                assertTrue(System.nanoTime() < deadline, "receive owner never waited");
                Thread.sleep(1);
            }
        }

        @Override
        public int waitForClientServerEvents(Duration timeout) {
            waiting = true;
            try {
                waits.incrementAndGet();
                RuntimeException failure = waitFailure;
                if (failure != null) {
                    waitFailure = null;
                    throw failure;
                }
                Runnable hook = duringWait;
                if (hook != null) {
                    duringWait = null;
                    hook.run();
                }
                return wake.await(timeout.toMillis(), TimeUnit.MILLISECONDS)
                        ? ZLinkBackendDealerSocket.EVENT_OWNER_WAKE
                        : 0;
            } catch (InterruptedException interruption) {
                Thread.currentThread().interrupt();
                return 0;
            } finally {
                waiting = false;
            }
        }

        @Override
        public void signalClientServerPoller() {
            wake.countDown();
        }

        @Override
        public boolean waitForReadable(Duration timeout) {
            return false;
        }

        @Override
        public void close() {
            if (waiting) {
                closedWhileWaiting.incrementAndGet();
            }
            closedBy = Thread.currentThread();
            closes.incrementAndGet();
            closed.countDown();
        }

        @Override
        public String name() {
            return "waiting";
        }

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public CompletionStage<Void> send(List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public systems.zlink.contracts.messaging.RequestSubmission submitRequestDirect(
                Message record, Duration timeout) {
            CompletionStage<Void> admitted = CompletableFuture.completedFuture(null);
            CompletionStage<List<Message>> reply = new CompletableFuture<>();
            return new systems.zlink.contracts.messaging.RequestSubmission() {
                @Override
                public systems.zlink.contracts.sockets.SubmitResult result() {
                    return systems.zlink.contracts.sockets.SubmitResult.OK;
                }

                @Override
                public CompletionStage<Void> admitted() {
                    return admitted;
                }

                @Override
                public CompletionStage<List<Message>> reply() {
                    return reply;
                }
            };
        }

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                List<Message> parts, Duration timeout, CompletableFuture<Void> requestAdmission) {
            return new CompletableFuture<>();
        }

        @Override
        public ZLinkBackendReceived recv(ZLinkBackendRecvMode mode) {
            return null;
        }
    }
}
