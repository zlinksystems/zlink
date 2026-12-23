package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** The forced stop ends the reply wait while a drain step may still be lowering it. */
final class ZLinkChannelReplyWaitTest {
    private static final Duration INITIAL = Duration.ofSeconds(1);
    private static final Duration REMAINING = Duration.ofMillis(500);

    private final ZLinkChannelSocketRegistry sockets = new ZLinkChannelSocketRegistry(null);
    private final AtomicReference<Duration> sendTimeout = new AtomicReference<>(INITIAL);
    private final AtomicReference<Thread> forcedStop = new AtomicReference<>();

    @Test
    void lateDrainStepDoesNotRestoreTheReplyWaitTheForcedStopEnded() throws Exception {
        sockets.registerServer("server", RoutingId.from("server"), router());

        sockets.setClientServerSendTimeout(REMAINING);

        forcedStop.get().join(TimeUnit.SECONDS.toMillis(10));
        assertEquals(Duration.ZERO, sendTimeout.get());
    }

    /** Starts the forced stop between the drain step's read of the timeout and its write. */
    private Duration readWhileTheForcedStopRuns() {
        Duration read = sendTimeout.get();
        var thread =
                Thread.ofPlatform()
                        .daemon()
                        .unstarted(() -> sockets.setClientServerSendTimeout(Duration.ZERO));
        if (forcedStop.compareAndSet(null, thread)) {
            thread.start();
            // It either finished, or waits until this drain step wrote its value.
            while (thread.isAlive() && thread.getState() != Thread.State.BLOCKED)
                Thread.onSpinWait();
        }
        return read;
    }

    private ZLinkBackendRouterSocket router() {
        return (ZLinkBackendRouterSocket)
                Proxy.newProxyInstance(
                        ZLinkBackendRouterSocket.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendRouterSocket.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "sendTimeout" -> readWhileTheForcedStopRuns();
                                    case "setSendTimeout" -> {
                                        sendTimeout.set((Duration) arguments[0]);
                                        yield null;
                                    }
                                    case "peerWeight" -> 100;
                                    case "hashCode" -> System.identityHashCode(proxy);
                                    case "equals" -> proxy == arguments[0];
                                    default -> null;
                                });
    }
}
