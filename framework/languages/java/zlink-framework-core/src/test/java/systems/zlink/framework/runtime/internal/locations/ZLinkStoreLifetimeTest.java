package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;

class ZLinkStoreLifetimeTest {
    private final ZLinkStoreLifetime store = new ZLinkStoreLifetime(new Object());
    private final RuntimeException failure = new IllegalStateException("operation failed");

    @Test
    void operationKeepsItsFailureWhenTheStopEndedTheStore() {
        store.expire();
        var call = store.submit(() -> false, ignored -> CompletableFuture.completedFuture(null));

        assertSame(failure, failureOf(call));
    }

    @Test
    void storeFailureThatIsNoStopIsReported() {
        var storeFailure = new IllegalArgumentException("store failed");
        var call =
                store.submit(() -> false, ignored -> CompletableFuture.failedFuture(storeFailure));

        assertSame(storeFailure, failureOf(call));
    }

    /** A call whose operation threw an Error has ended, so the close does not wait for it. */
    @Test
    void closeDoesNotWaitForAnOperationThatThrewAnError() {
        var missing = new NoClassDefFoundError("provider/Removed");

        assertSame(
                missing,
                assertThrows(
                        NoClassDefFoundError.class,
                        () ->
                                store.<Void>submit(
                                        () -> false,
                                        ignored -> {
                                            throw missing;
                                        })));
        assertTrue(store.close().toCompletableFuture().isDone());
    }

    @Test
    void hostRelocationSection14Renewal() {
        var held = new CompletableFuture<Object>();
        var active = store.submit(ZLinkStoreLifetime.RENEWAL, signal -> held);
        store.expire();
        assertTrue(!store.handedOff());
        assertTrue(!active.toCompletableFuture().isDone());
        held.complete(this);
        assertSame(this, active.toCompletableFuture().join());
        var renewal =
                store.submit(
                        ZLinkStoreLifetime.RENEWAL,
                        signal -> {
                            assertTrue(!signal.isCancellationRequested());
                            return CompletableFuture.completedFuture(this);
                        });
        assertSame(this, renewal.toCompletableFuture().join());
        store.stopRenewals();
        assertSame(
                failure,
                failureOf(
                        store.submit(
                                ZLinkStoreLifetime.RENEWAL,
                                ignored -> CompletableFuture.completedFuture(null))));
    }

    @Test
    void hostRelocationSection14StoreCleanup() {
        var held = new CompletableFuture<Object>();
        var active = store.submit(ZLinkStoreLifetime.RENEWAL, signal -> held);
        store.expire();
        assertTrue(!store.handedOff());
        store.stopRenewals();
        assertSame(failure, failureOf(active));
        assertTrue(store.handedOff());
        assertTrue(store.close().toCompletableFuture().isDone());
        held.complete(this);
    }

    private Throwable failureOf(CompletionStage<?> call) {
        var observed = ZLinkStoreLifetime.afterFailure(failure, call).toCompletableFuture();
        return assertThrows(CompletionException.class, observed::join).getCause();
    }
}
