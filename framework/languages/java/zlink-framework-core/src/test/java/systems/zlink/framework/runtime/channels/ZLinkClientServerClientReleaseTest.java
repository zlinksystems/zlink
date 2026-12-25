package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicBoolean;

/** The forced stop ends the ClientServer waits without closing a DEALER that is still in use. */
final class ZLinkClientServerClientReleaseTest {
    private static final long WAIT_SECONDS = 20;

    private final CompletableFuture<Thread> poller = new CompletableFuture<>();
    private final CountDownLatch pollerSignalled = new CountDownLatch(1);
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch leave = new CountDownLatch(1);
    private final AtomicBoolean closed = new AtomicBoolean();
    private final AtomicBoolean closedDuringUse = new AtomicBoolean();
    private final ZLinkClientServerClientRuntime client =
            new ZLinkClientServerClientRuntime(
                    "work",
                    dealer(),
                    () -> {},
                    (ignoredChannel, ignoredFailure) -> {},
                    System::nanoTime);

    @AfterEach
    void close() {
        leave.countDown();
        client.close();
    }

    @Test
    void releaseClosesTheDealerAfterTheLaneTurnThatConnectsIt() throws Exception {
        assertDealerClosesAfter(() -> client.addManualEndpoint("tcp://127.0.0.1:1"));

        assertEquals(1, client.connectedEndpointCount());
        client.addManualEndpoint("tcp://127.0.0.1:2");
        assertEquals(1, client.connectedEndpointCount(), "a released client connects nothing");
    }

    @Test
    void releaseClosesTheDealerAfterTheSubmissionInProgress() throws Exception {
        assertDealerClosesAfter(
                () -> client.sendRecord(Message.from(new byte[] {1})).toCompletableFuture());

        var refused =
                client.sendRecord(Message.from(new byte[] {2}))
                        .handle((ignored, failure) -> failure)
                        .toCompletableFuture()
                        .get(WAIT_SECONDS, TimeUnit.SECONDS);
        assertEquals(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, ((ZLinkFrameworkException) refused).kind());
    }

    private void assertDealerClosesAfter(Runnable use) throws Exception {
        Thread owner = poller.get(WAIT_SECONDS, TimeUnit.SECONDS);
        CompletableFuture<Void> used = CompletableFuture.runAsync(use);
        assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));

        client.releaseWaits();
        assertEquals(0, pollerSignalled.getCount(), "the release wakes the poller thread");
        // The poller thread either waits for the use or has closed the DEALER and ended.
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (owner.getState() != Thread.State.WAITING && owner.isAlive()) {
            assertTrue(System.nanoTime() < deadline, "the poller thread did not stop");
            owner.join(1);
        }
        assertFalse(closed.get(), "the DEALER closed while a call was using it");

        leave.countDown();
        used.get(WAIT_SECONDS, TimeUnit.SECONDS);
        owner.join(TimeUnit.SECONDS.toMillis(WAIT_SECONDS));
        assertFalse(owner.isAlive());
        assertTrue(closed.get());
        assertFalse(closedDuringUse.get());
    }

    private Object use(Object result) throws InterruptedException {
        entered.countDown();
        leave.await();
        if (closed.get()) closedDuringUse.set(true);
        return result;
    }

    private ZLinkBackendDealerSocket dealer() {
        return (ZLinkBackendDealerSocket)
                Proxy.newProxyInstance(
                        getClass().getClassLoader(),
                        new Class<?>[] {ZLinkBackendDealerSocket.class},
                        (proxy, method, args) ->
                                switch (method.getName()) {
                                    case "waitForClientServerEvents" -> {
                                        poller.complete(Thread.currentThread());
                                        yield pollerSignalled.await(
                                                        ((Duration) args[0]).toMillis(),
                                                        TimeUnit.MILLISECONDS)
                                                ? ZLinkBackendDealerSocket.EVENT_OWNER_WAKE
                                                : 0;
                                    }
                                    case "signalClientServerPoller" -> {
                                        pollerSignalled.countDown();
                                        yield null;
                                    }
                                    case "connect" -> use(null);
                                    case "sendDirect" ->
                                            use(CompletableFuture.completedFuture(null));
                                    case "close" -> {
                                        closed.set(true);
                                        yield null;
                                    }
                                    case "connectionAttemptsSnapshot" -> List.of();
                                    default -> null;
                                });
    }
}
