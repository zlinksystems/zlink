/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;
import static org.junit.jupiter.api.Assertions.fail;

import org.junit.jupiter.api.Test;

import systems.zlink.TestSupport;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.errors.ZlinkRecvException;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.eventing.ZlinkTimer;
import systems.zlink.contracts.sockets.RecvResult;

import java.time.Duration;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

public class TimerCloseContractTest {
    @Test
    public void failedTimerCloseCanBeRetriedAfterPollerRemoval() {
        TestSupport.assumeNative();

        try (ZlinkTimer timer = Zlink.createTimer();
                Poller poller = Zlink.createPoller()) {
            poller.add(timer, 1);

            ZlinkCloseException failure = assertThrows(ZlinkCloseException.class, timer::close);
            assertEquals(CloseResult.BUSY, failure.getResult());
            assertTrue(poller.remove(timer));

            timer.close();
            assertThrows(IllegalStateException.class, () -> timer.start(Duration.ofMillis(1), 1));
        }
    }

    @Test
    public void closeWaitsForBlockedRecvBeforeDestroy() throws Exception {
        TestSupport.assumeNative();

        ExecutorService workers = Executors.newSingleThreadExecutor();
        try (ZlinkTimer timer = Zlink.createTimer()) {
            timer.start(Duration.ofSeconds(10), 1);
            CountDownLatch entered = new CountDownLatch(1);
            AtomicReference<Throwable> recvFailure = new AtomicReference<>();

            Future<?> recvFuture =
                    workers.submit(
                            () -> {
                                entered.countDown();
                                try {
                                    timer.recv();
                                } catch (Throwable ex) {
                                    recvFailure.set(ex);
                                }
                            });

            assertTrue(entered.await(5, TimeUnit.SECONDS));
            Thread.sleep(50);

            timer.close();
            recvFuture.get(5, TimeUnit.SECONDS);

            Throwable failure = recvFailure.get();
            if (failure != null) {
                assertTrue(failure instanceof ZlinkRecvException);
                assertEquals(RecvResult.NO_DATA, ((ZlinkRecvException) failure).getResult());
            }
            assertThrows(IllegalStateException.class, () -> timer.start(Duration.ofMillis(1), 1));
        } finally {
            workers.shutdownNow();
        }
    }

    @Test
    public void concurrentStartAndCloseOnlySucceedOrThrowIllegalState() throws Exception {
        TestSupport.assumeNative();

        ExecutorService workers = Executors.newFixedThreadPool(2);
        try {
            for (int i = 0; i < 200; i++) {
                ZlinkTimer timer = Zlink.createTimer();
                CountDownLatch startGate = new CountDownLatch(1);
                AtomicReference<Throwable> unexpected = new AtomicReference<>();

                Future<?> startFuture =
                        workers.submit(
                                () -> {
                                    try {
                                        startGate.await();
                                        timer.start(Duration.ofMillis(1), 1);
                                    } catch (IllegalStateException expected) {
                                        // Expected when close() wins the race.
                                    } catch (Throwable ex) {
                                        unexpected.compareAndSet(null, ex);
                                    }
                                });

                Future<?> closeFuture =
                        workers.submit(
                                () -> {
                                    try {
                                        startGate.await();
                                        timer.close();
                                    } catch (Throwable ex) {
                                        unexpected.compareAndSet(null, ex);
                                    }
                                });

                startGate.countDown();
                startFuture.get(5, TimeUnit.SECONDS);
                closeFuture.get(5, TimeUnit.SECONDS);

                if (unexpected.get() != null) {
                    fail("unexpected failure on iteration " + i + ": " + unexpected.get());
                }
                assertThrows(
                        IllegalStateException.class, () -> timer.start(Duration.ofMillis(1), 1));
            }
        } finally {
            workers.shutdownNow();
        }
    }
}
