package systems.zlink.framework.testsupport;

import static org.junit.jupiter.api.Assertions.assertTrue;

import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

/** Holds every common-pool worker until the test has observed infrastructure progress. */
public final class CommonPoolOccupation implements AutoCloseable {
    private final CountDownLatch release = new CountDownLatch(1);

    public CommonPoolOccupation() throws InterruptedException {
        var pool = ForkJoinPool.commonPool();
        assertTrue(pool.getParallelism() > 1, "Async futures must use the common pool");
        var entered = new CountDownLatch(pool.getParallelism());
        boolean occupied = false;
        try {
            for (int worker = 0; worker < pool.getParallelism(); worker++) {
                pool.execute(
                        () -> {
                            entered.countDown();
                            try {
                                release.await();
                            } catch (InterruptedException interrupted) {
                                Thread.currentThread().interrupt();
                            }
                        });
            }
            occupied = entered.await(5, TimeUnit.SECONDS);
            assertTrue(occupied, "All common-pool workers must enter before the operation starts");
        } finally {
            if (!occupied) close();
        }
    }

    @Override
    public void close() {
        release.countDown();
    }
}
