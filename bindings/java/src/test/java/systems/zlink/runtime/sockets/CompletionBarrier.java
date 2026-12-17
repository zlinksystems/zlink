/* SPDX-License-Identifier: MPL-2.0 */
package systems.zlink.runtime.sockets;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import systems.zlink.TestSupport;

final class CompletionBarrier implements Runnable {
    private final CountDownLatch entered = new CountDownLatch(1);
    private final CountDownLatch resume = new CountDownLatch(1);

    @Override
    public void run() {
        entered.countDown();
        await(resume);
    }

    void awaitEntry() {
        await(entered);
    }

    void release() {
        resume.countDown();
    }

    private static void await(CountDownLatch latch) {
        try {
            assertTrue(latch.await(TestSupport.DEFAULT_TIMEOUT_MS, TimeUnit.MILLISECONDS));
        } catch (InterruptedException failure) {
            Thread.currentThread().interrupt();
            throw new AssertionError(failure);
        }
    }
}
