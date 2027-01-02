package systems.zlink.stream.connector;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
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
        var pool = ForkJoinPool.commonPool();
        int parallelism = pool.getParallelism();
        var workersEntered = new CountDownLatch(parallelism);
        var workersExited = new CountDownLatch(parallelism);
        CompletableFuture<Void> commonPoolProbe = null;
        CountDownLatch timerExited = occupyJdkTimer ? new CountDownLatch(1) : null;
        CompletableFuture<Void> jdkTimerProbe = null;
        try {
            for (int worker = 0; worker < parallelism; worker++) {
                pool.execute(() -> occupy(workersEntered, workersExited, release));
            }
            assertTrue(workersEntered.await(5, TimeUnit.SECONDS), "Common pool was not occupied");
            commonPoolProbe = CompletableFuture.runAsync(() -> {}, pool);

            if (occupyJdkTimer) {
                // orTimeout runs its completion on the JDK scheduler even with the pool occupied.
                var timerEntered = new CountDownLatch(1);
                var timer = new CompletableFuture<Void>();
                timer.whenComplete((ignored, error) -> occupy(timerEntered, timerExited, release));
                timer.completeOnTimeout(null, 1, TimeUnit.MILLISECONDS);
                assertTrue(timerEntered.await(5, TimeUnit.SECONDS), "JDK timer was not occupied");
                jdkTimerProbe =
                        new CompletableFuture<Void>()
                                .completeOnTimeout(null, 1, TimeUnit.MILLISECONDS);
            }

            long start = System.nanoTime();
            var result = observation.submit(connector).toCompletableFuture();
            try {
                if (observation == Observation.NONE) {
                    assertNull(result.get(5, TimeUnit.SECONDS));
                } else {
                    var error =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> result.get(5, TimeUnit.SECONDS));
                    assertEquals(
                            ZLinkStreamErrorCode.VALIDATION_FAILED,
                            assertInstanceOf(ZLinkStreamException.class, error.getCause())
                                    .errorCode());
                }
                long elapsed = System.nanoTime() - start;
                assertTrue(
                        elapsed >= TIMEOUT.minusMillis(20).toNanos(), "Completed before deadline");
                assertFalse(
                        commonPoolProbe.isDone(),
                        "Common pool must remain occupied while observation times out");
                if (jdkTimerProbe != null) {
                    assertFalse(
                            jdkTimerProbe.isDone(),
                            "JDK timer must remain occupied while observation times out");
                }
            } finally {
                result.cancel(false);
            }
        } finally {
            release.countDown();
            assertTrue(
                    workersExited.await(5, TimeUnit.SECONDS),
                    "Occupied common pool workers must exit");
            if (commonPoolProbe != null) {
                commonPoolProbe.get(5, TimeUnit.SECONDS);
            }
            if (timerExited != null) {
                assertTrue(timerExited.await(5, TimeUnit.SECONDS), "Occupied JDK timer must exit");
            }
            if (jdkTimerProbe != null) {
                jdkTimerProbe.get(5, TimeUnit.SECONDS);
            }
        }
    }

    private static void occupy(
            CountDownLatch entered, CountDownLatch exited, CountDownLatch release) {
        entered.countDown();
        try {
            release.await();
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
        } finally {
            exited.countDown();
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
