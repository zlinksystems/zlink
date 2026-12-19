package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.DealerSocket;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;

import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkJavaSocketReceiveOwnerTest {
    private static final Duration OPERATION_TIMEOUT = Duration.ofSeconds(2);

    @Test
    void subscriberReadinessDoesNotClaimAnUnsupportedCompletionQueue() {
        try (var context = Zlink.createContext();
                var subscriber = new ZLinkJavaSubscriberSocket(context.createSubSocket())) {
            assertDoesNotThrow(() -> subscriber.waitForReadable(Duration.ZERO));
        }
    }

    @Test
    void dealerRequestReplyArrivesThroughTheReceivePollerCompletionOwner() throws Exception {
        String endpoint = "inproc://receive-owner-dealer-request-" + System.nanoTime();
        try (var context = Zlink.createContext();
                DealerSocket nativeDealer = context.createDealerSocket();
                RouterSocket nativeRouter = context.createRouterSocket();
                Received request = new Received()) {
            nativeRouter.options().recvTimeout(OPERATION_TIMEOUT);
            nativeRouter.bind(endpoint);
            nativeDealer.connect(endpoint);
            ZLinkJavaDealerSocket dealer = new ZLinkJavaDealerSocket(nativeDealer);
            try {
                // The ClientServer control tick is the socket's receive and
                // completion owner. It registers before submit and drives the
                // public poller again after the reply becomes ready.
                dealer.waitForReadable(Duration.ZERO);

                List<Message> parts = List.of(Message.from("ping"));
                CompletionStage<ZLinkBackendReceived> reply =
                        dealer.request(parts, OPERATION_TIMEOUT, null, null);
                assertTrue(nativeRouter.recv(request, RecvFlags.NONE));
                request.reply().message(Message.from("pong")).submit();
                dealer.waitForReadable(OPERATION_TIMEOUT);

                try (ZLinkBackendReceived received =
                        reply.toCompletableFuture()
                                .get(OPERATION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS)) {
                    assertEquals("pong", received.parts().get(0).toUtf8String());
                } finally {
                    parts.forEach(Message::close);
                }
            } finally {
                dealer.close();
            }
        }
    }

    @Test
    void routerTopologyEntryDoesNotWaitForTheReceiveOwner() throws Exception {
        String endpoint = "inproc://receive-owner-topology-" + System.nanoTime();
        String additionalEndpoint = endpoint + "-additional";
        try (var context = Zlink.createContext();
                RouterSocket nativeRouter = context.createRouterSocket();
                DealerSocket nativeDealer = context.createDealerSocket();
                ExecutorService executor = Executors.newFixedThreadPool(2)) {
            nativeRouter.options().recvTimeout(Duration.ofSeconds(5));
            ZLinkJavaRouterSocket router = new ZLinkJavaRouterSocket(nativeRouter);
            router.bind(endpoint);
            nativeDealer.connect(endpoint);
            AtomicReference<Thread> receiveOwner = new AtomicReference<>();
            Future<?> receive =
                    executor.submit(
                            () -> {
                                receiveOwner.set(Thread.currentThread());
                                try (Received received = new Received()) {
                                    assertTrue(router.recv(received, ZLinkBackendRecvMode.BLOCK));
                                }
                            });
            awaitReceiveEntry(receiveOwner, ZLinkJavaRouterSocket.class);
            Future<?> topology = executor.submit(() -> router.connect(additionalEndpoint));

            try {
                assertDoesNotThrow(() -> topology.get(1, TimeUnit.SECONDS));
            } finally {
                send(nativeDealer, "release-topology");
                receive.get(OPERATION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                router.close();
            }
        }
    }

    @Test
    void routerReceiveFlowEntryDoesNotWaitForTheReceiveOwner() throws Exception {
        String endpoint = "inproc://receive-owner-router-" + System.nanoTime();
        try (var context = Zlink.createContext();
                RouterSocket nativeRouter = context.createRouterSocket();
                DealerSocket nativeDealer = context.createDealerSocket();
                ExecutorService executor = Executors.newFixedThreadPool(2)) {
            nativeRouter.options().recvTimeout(Duration.ofSeconds(5));
            nativeRouter.bind(endpoint);
            nativeDealer.connect(endpoint);
            ZLinkJavaRouterSocket router = new ZLinkJavaRouterSocket(nativeRouter);
            AtomicReference<Thread> receiveOwner = new AtomicReference<>();
            Future<?> receive =
                    executor.submit(
                            () -> {
                                receiveOwner.set(Thread.currentThread());
                                try (Received received = new Received()) {
                                    assertTrue(router.recv(received, ZLinkBackendRecvMode.BLOCK));
                                }
                            });
            awaitReceiveEntry(receiveOwner, ZLinkJavaRouterSocket.class);
            Future<?> flow =
                    executor.submit(() -> router.setReceiveFlowState(ReceiveFlowState.RUNNING));

            try {
                assertDoesNotThrow(() -> flow.get(1, TimeUnit.SECONDS));
            } finally {
                send(nativeDealer, "release-router");
                receive.get(OPERATION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
                router.close();
            }
        }
    }

    private static void awaitReceiveEntry(AtomicReference<Thread> owner, Class<?> wrapperType)
            throws Exception {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(1);
        while (true) {
            Thread thread = owner.get();
            if (thread != null) {
                for (StackTraceElement frame : thread.getStackTrace()) {
                    if (frame.getClassName().equals(wrapperType.getName())
                            && frame.getMethodName().equals("recv")) {
                        return;
                    }
                }
            }
            if (System.nanoTime() >= deadline) {
                throw new AssertionError(
                        "receive owner did not enter " + wrapperType.getSimpleName());
            }
            Thread.sleep(1);
        }
    }

    private static void send(DealerSocket socket, String value) throws Exception {
        try (Message message = Message.from(value)) {
            socket.send()
                    .message(message)
                    .submit()
                    .admitted()
                    .toCompletableFuture()
                    .get(OPERATION_TIMEOUT.toMillis(), TimeUnit.MILLISECONDS);
        }
    }
}
