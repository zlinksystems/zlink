package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.Proxy;
import java.net.URI;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.TimeUnit;

final class ZLinkStreamObservationTimeoutTest {
    private static final ZLinkStreamConnectorOptions OPTIONS =
            new ZLinkStreamConnectorOptions(
                    URI.create("tcp://127.0.0.1:1"),
                    ZLinkStreamDispatchMode.MANUAL,
                    Duration.ofSeconds(5),
                    1024);
    private static final Duration TIMEOUT = Duration.ofMillis(150);
    private static final Duration TOLERANCE = Duration.ofMillis(750);

    @ParameterizedTest
    @EnumSource(Observation.class)
    void defaultConnectorCompletesWithCommonPoolAndJdkTimerOccupied(Observation observation)
            throws Exception {
        assertTimeout(observation, new DefaultZLinkStreamConnector(OPTIONS), true);
    }

    @ParameterizedTest
    @EnumSource(Observation.class)
    void interfaceDefaultCompletesWithCommonPoolOccupied(Observation observation) throws Exception {
        assertTimeout(observation, interfaceDefaultConnector(), observation == Observation.WAIT);
    }

    private static void assertTimeout(
            Observation observation, ZLinkStreamConnector connector, boolean occupyJdkTimer)
            throws Exception {
        CountDownLatch release = new CountDownLatch(1);
        try {
            var pool = ForkJoinPool.commonPool();
            assertTrue(pool.getParallelism() > 1, "Async futures must use the common pool");
            var workersEntered = new CountDownLatch(pool.getParallelism());
            for (int worker = 0; worker < pool.getParallelism(); worker++) {
                pool.execute(() -> occupy(workersEntered, release));
            }
            assertTrue(workersEntered.await(5, TimeUnit.SECONDS), "Common pool was not occupied");

            if (occupyJdkTimer) {
                // orTimeout runs its completion on the JDK scheduler even with the pool occupied.
                var timerEntered = new CountDownLatch(1);
                var timer = new CompletableFuture<Void>();
                timer.whenComplete((ignored, error) -> occupy(timerEntered, release));
                timer.completeOnTimeout(null, 1, TimeUnit.MILLISECONDS);
                assertTrue(timerEntered.await(5, TimeUnit.SECONDS), "JDK timer was not occupied");
            }

            long start = System.nanoTime();
            var result = observation.submit(connector).toCompletableFuture();
            long upperBound = TIMEOUT.plus(TOLERANCE).toNanos();
            try {
                long remaining = upperBound - (System.nanoTime() - start);
                if (observation == Observation.NONE) {
                    assertNull(result.get(remaining, TimeUnit.NANOSECONDS));
                } else {
                    var error =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> result.get(remaining, TimeUnit.NANOSECONDS));
                    assertEquals(
                            ZLinkStreamErrorCode.VALIDATION_FAILED,
                            assertInstanceOf(ZLinkStreamException.class, error.getCause())
                                    .errorCode());
                }
                long elapsed = System.nanoTime() - start;
                assertTrue(
                        elapsed >= TIMEOUT.minusMillis(20).toNanos(), "Completed before deadline");
                assertTrue(elapsed <= upperBound, "Completed after deadline tolerance");
            } finally {
                result.cancel(false);
            }
        } finally {
            release.countDown();
        }
    }

    private static void occupy(CountDownLatch entered, CountDownLatch release) {
        entered.countDown();
        try {
            release.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        }
    }

    private static ZLinkStreamConnector interfaceDefaultConnector() {
        return (ZLinkStreamConnector)
                Proxy.newProxyInstance(
                        ZLinkStreamConnector.class.getClassLoader(),
                        new Class<?>[] {ZLinkStreamConnector.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "options" -> OPTIONS;
                                    case "on" -> (AutoCloseable) () -> {};
                                    default ->
                                            InvocationHandler.invokeDefault(
                                                    proxy, method, arguments);
                                });
    }

    private enum Observation {
        WAIT,
        SEQUENCE,
        NONE;

        CompletionStage<?> submit(ZLinkStreamConnector connector) {
            return switch (this) {
                case WAIT -> connector.waitFor("Push").timeout(TIMEOUT).submit();
                case SEQUENCE ->
                        connector
                                .waitForSequence("Push")
                                .expect(message -> true)
                                .timeout(TIMEOUT)
                                .submit();
                case NONE -> connector.expectNone("Push").within(TIMEOUT).submit();
            };
        }
    }
}
