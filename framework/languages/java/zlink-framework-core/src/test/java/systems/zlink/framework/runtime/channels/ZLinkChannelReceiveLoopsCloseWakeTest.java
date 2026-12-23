package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.Arrays;
import java.util.List;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;

/**
 * Closing the receive loops ends a native wait that has no reason to end by itself. Every wait in
 * these tests lasts {@link #NATIVE_WAIT}, so only a wake-up lets the owner exit before the close
 * deadline.
 */
final class ZLinkChannelReceiveLoopsCloseWakeTest {
    private static final Duration NATIVE_WAIT = Duration.ofSeconds(90);
    private static final long CLOSE_DEADLINE_SECONDS = 30;

    @Test
    void closeWakesTheRequestOwnerInsideItsNativeWait() throws Exception {
        closeDuringNativeWait(ZLinkChannelReceiveLoopsCloseWakeTest::startRequest);
    }

    @Test
    void closeWakesTheRouteOwnerInsideItsNativeWait() throws Exception {
        closeDuringNativeWait(ZLinkChannelReceiveLoopsCloseWakeTest::startRoute);
    }

    @Test
    void closeJustBeforeTheNativeWaitIsNotMissed() throws Exception {
        CountDownLatch waitRequested = new CountDownLatch(1);
        CountDownLatch enterWait = new CountDownLatch(1);
        closeWhile(
                ZLinkChannelReceiveLoopsCloseWakeTest::startRequest,
                () -> {
                    waitRequested.countDown();
                    awaitUninterruptibly(enterWait);
                },
                () -> assertTrue(waitRequested.await(CLOSE_DEADLINE_SECONDS, TimeUnit.SECONDS)),
                enterWait::countDown);
    }

    private static void closeDuringNativeWait(LoopStart start) throws Exception {
        closeWhile(
                start,
                () -> {},
                ZLinkChannelReceiveLoopsCloseWakeTest::awaitOwnerInNativeWait,
                () -> {});
    }

    private static void closeWhile(
            LoopStart start, Runnable beforeWait, Step ownerReady, Runnable afterClose)
            throws Exception {
        var adapter =
                new ZLinkJavaBackendAdapterFactory()
                        .createChannelAdapter(
                                new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)));
        try (var queue =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null));
                var context = adapter.createContext();
                var router = adapter.createRouterSocket(context)) {
            router.bind("inproc://receive-loop-close-wake-" + System.nanoTime());
            List<Throwable> failures = new CopyOnWriteArrayList<>();
            var loops = new ZLinkChannelReceiveLoops(queue);
            start.accept(loops, waitingFor(router, beforeWait), failures);
            ownerReady.run();

            loops.close();
            afterClose.run();
            CompletableFuture.runAsync(loops::awaitTermination)
                    .get(CLOSE_DEADLINE_SECONDS, TimeUnit.SECONDS);

            assertEquals(List.of(), failures);
            // The owner has exited and the socket is closed: another close touches neither.
            router.close();
            loops.close();
        }
    }

    private static void startRequest(
            ZLinkChannelReceiveLoops loops,
            ZLinkBackendRouterSocket router,
            List<Throwable> failures) {
        loops.startRequest(router, (received, permit) -> false, failures::add);
    }

    private static void startRoute(
            ZLinkChannelReceiveLoops loops,
            ZLinkBackendRouterSocket router,
            List<Throwable> failures) {
        loops.startRoute(router, new Object(), () -> {}, received -> {}, failures::add);
    }

    /** Delegates to the real socket and replaces only the wait length. */
    private static ZLinkBackendRouterSocket waitingFor(
            ZLinkBackendRouterSocket router, Runnable beforeWait) {
        return (ZLinkBackendRouterSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendRouterSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendRouterSocket.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("waitForReadable")) {
                                beforeWait.run();
                                return router.waitForReadable(NATIVE_WAIT);
                            }
                            try {
                                return method.invoke(router, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static void awaitOwnerInNativeWait() throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(CLOSE_DEADLINE_SECONDS);
        while (!anyThreadInNativeWait()) {
            assertTrue(System.nanoTime() < deadline, "receive owner did not enter native wait");
            Thread.sleep(1);
        }
    }

    private static boolean anyThreadInNativeWait() {
        return Thread.getAllStackTraces().entrySet().stream()
                .filter(entry -> entry.getKey().getName().equals("zlink-java-channel-runtime"))
                .flatMap(entry -> Arrays.stream(entry.getValue()))
                .anyMatch(frame -> frame.getMethodName().equals("pollerWait"));
    }

    private static void awaitUninterruptibly(CountDownLatch latch) {
        boolean interrupted = false;
        while (true) {
            try {
                latch.await();
                break;
            } catch (InterruptedException interruption) {
                interrupted = true;
            }
        }
        if (interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    @FunctionalInterface
    private interface LoopStart {
        void accept(
                ZLinkChannelReceiveLoops loops,
                ZLinkBackendRouterSocket router,
                List<Throwable> failures);
    }

    @FunctionalInterface
    private interface Step {
        void run() throws Exception;
    }
}
