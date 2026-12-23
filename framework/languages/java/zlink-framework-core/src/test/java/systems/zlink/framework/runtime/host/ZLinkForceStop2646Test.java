package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;

import java.time.Duration;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;

final class ZLinkForceStop2646Test {
    @Test
    void expiredStoreStageDoesNotStartButLocalCleanupRuns() {
        var shutdown = new ZLinkFrameworkShutdown(() -> true);
        var storeStarted = new AtomicBoolean();
        var localClosed = new AtomicBoolean();
        shutdown.deferCloseStage(
                "local",
                () -> {
                    localClosed.set(true);
                    return CompletableFuture.completedFuture(null);
                });
        shutdown.deferStage(
                "store",
                () -> {
                    storeStarted.set(true);
                    return CompletableFuture.completedFuture(null);
                });
        assertThrows(
                CompletionException.class,
                () -> shutdown.closeAsync().toCompletableFuture().join());
        assertFalse(storeStarted.get());
        assertTrue(localClosed.get());
    }

    @Test
    void stageThatThrowsAnErrorDoesNotSkipTheLocalCleanup() {
        var shutdown = new ZLinkFrameworkShutdown(() -> false);
        var localClosed = new AtomicBoolean();
        var error = new AssertionError("injected stage error");
        shutdown.deferCloseStage(
                "local",
                () -> {
                    localClosed.set(true);
                    return CompletableFuture.completedFuture(null);
                });
        shutdown.deferCloseStage(
                "broken",
                () -> {
                    throw error;
                });
        var failure =
                assertThrows(
                        CompletionException.class,
                        () -> shutdown.closeAsync().toCompletableFuture().join());
        assertSame(error, failure.getCause().getCause());
        assertTrue(localClosed.get());
    }

    @Test
    void inFlightStoreStageSettlesBeforeLocalCleanupAndTerminal() throws Exception {
        var pending = new CompletableFuture<Void>();
        var localClosed = new AtomicBoolean();
        var shutdown =
                new ZLinkFrameworkShutdown(
                        ZLinkDrainDeadline.after(Duration.ofMillis(20))::expired);
        shutdown.deferCloseStage(
                "local",
                () -> {
                    localClosed.set(true);
                    return CompletableFuture.completedFuture(null);
                });
        shutdown.deferStage("store", () -> pending);
        var stopping = shutdown.closeAsync().toCompletableFuture();
        assertThrows(TimeoutException.class, () -> stopping.get(40, TimeUnit.MILLISECONDS));
        assertFalse(localClosed.get());
        pending.complete(null);
        assertThrows(CompletionException.class, stopping::join);
        assertTrue(localClosed.get());
    }
}
