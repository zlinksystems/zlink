package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;

import systems.zlink.contracts.core.Zlink;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationReason;

import java.net.ServerSocket;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;

final class ZLinkFanoutPublishShutdownTest {
    // Below the longer send timeout, so a stop that waits for that timeout fails.
    private static final long WAIT_SECONDS = 30;
    private static final String CHANNEL = "events";
    private static final String TOPIC = "topic";
    private static final String PAYLOAD = "x".repeat(60_000);

    private enum Stop {
        BEFORE_DEADLINE,
        AT_DEADLINE,
        CLOSE
    }

    @ParameterizedTest
    @EnumSource(Stop.class)
    void stopSettlesPublicationsInsideTheBinding(Stop stop) throws Exception {
        String endpoint;
        try (var port = new ServerSocket(0, 1, java.net.InetAddress.getByName("127.0.0.1"))) {
            endpoint = "tcp://127.0.0.1:" + port.getLocalPort();
        }
        var backend = new ZLinkFanoutNoDropTest.LowHwmBackendProvider();
        var options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel(CHANNEL)
                .setNoDrop(true)
                .setSendTimeout(
                        stop == Stop.AT_DEADLINE ? Duration.ofSeconds(60) : Duration.ofSeconds(3))
                .enablePublisher(endpoint);
        var runtime = ZLinkFrameworkRuntimeTestAccess.start(options, backend);
        var publisherDone = new CompletableFuture<Void>();
        boolean stopping = false;
        try (var peer = Zlink.createContext();
                var subscriber = peer.createSubSocket()) {
            subscriber.options().linger(Duration.ZERO);
            subscriber.options().recvHwm(4_096);
            subscriber.options().recvBuffer(ZLinkFanoutNoDropTest.SOCKET_BUFFER_BYTES);
            subscriber.setSubscription(TOPIC);
            subscriber.connect(endpoint);
            fillPublisher(backend);
            var publisher =
                    Thread.ofPlatform()
                            .daemon()
                            .start(
                                    () -> {
                                        try {
                                            runtime.fanout()
                                                    .publish(CHANNEL, TOPIC, PAYLOAD)
                                                    .submit()
                                                    .whenComplete(
                                                            (ignored, failure) -> {
                                                                if (failure == null)
                                                                    publisherDone.complete(null);
                                                                else
                                                                    publisherDone
                                                                            .completeExceptionally(
                                                                                    failure);
                                                            });
                                        } catch (Throwable failure) {
                                            publisherDone.completeExceptionally(failure);
                                        }
                                    });
            awaitNativePublish(publisher);
            stopping = true;
            if (stop == Stop.CLOSE) {
                awaitStop(CompletableFuture.runAsync(runtime::close));
            } else {
                // The send timeout is far below this deadline, or far above it.
                var deadline = Duration.ofSeconds(stop == Stop.AT_DEADLINE ? 2 : 20);
                long started = System.nanoTime();
                var result = awaitStop(runtime.shutdown(deadline).toCompletableFuture());
                if (stop == Stop.AT_DEADLINE) {
                    assertEquals(ZLinkFrameworkTerminationOutcome.FORCE_STOPPED, result.outcome());
                    assertEquals(
                            ZLinkFrameworkTerminationReason.DEADLINE_EXCEEDED, result.reason());
                    assertTrue(System.nanoTime() - started >= deadline.toNanos());
                } else {
                    assertEquals(ZLinkFrameworkTerminationOutcome.STOPPED, result.outcome());
                    assertEquals(ZLinkFrameworkTerminationReason.NONE, result.reason());
                }
                awaitStop(CompletableFuture.runAsync(runtime::close));
            }
            var publication =
                    assertThrows(
                            ExecutionException.class,
                            () -> publisherDone.get(WAIT_SECONDS, TimeUnit.SECONDS));
            var failure = assertInstanceOf(ZLinkFrameworkException.class, publication.getCause());
            assertEquals(
                    stop == Stop.AT_DEADLINE
                            ? ZLinkFrameworkErrorKind.SHUTTING_DOWN
                            : ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    failure.kind());
        } finally {
            if (!stopping) awaitStop(CompletableFuture.runAsync(runtime::close));
        }
    }

    private static void fillPublisher(ZLinkFanoutNoDropTest.LowHwmBackendProvider backend)
            throws TimeoutException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        long fullSince = 0;
        while (System.nanoTime() < limit) {
            if (backend.tryPublishNoWait(PAYLOAD)) {
                fullSince = 0;
            } else {
                long now = System.nanoTime();
                // A slow machine refuses a publication for a moment before the buffers are full.
                if (fullSince == 0) fullSince = now;
                else if (now - fullSince >= TimeUnit.SECONDS.toNanos(1)) return;
            }
            Thread.yield();
        }
        throw new TimeoutException("observe publisher backpressure before submitting");
    }

    private static void awaitNativePublish(Thread publisher) throws TimeoutException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        // Consecutive native observations distinguish backpressure from an ordinary submit.
        long entered = 0;
        while (publisher.isAlive() && System.nanoTime() < limit) {
            boolean inside = false;
            for (var frame : publisher.getStackTrace()) {
                if (frame.getClassName().endsWith(".Native")
                        && frame.getMethodName().equals("publish")) {
                    inside = true;
                    break;
                }
            }
            long now = System.nanoTime();
            if (!inside) entered = 0;
            else if (entered == 0) entered = now;
            else if (now - entered >= TimeUnit.MILLISECONDS.toNanos(50)) return;
            Thread.yield();
        }
        throw new TimeoutException("observe a publication inside the binding before stopping");
    }

    private static <T> T awaitStop(CompletableFuture<T> stop) throws Exception {
        try {
            return stop.get(WAIT_SECONDS, TimeUnit.SECONDS);
        } catch (TimeoutException expired) {
            throw new AssertionError("stop completes after binding submissions settle", expired);
        }
    }
}
