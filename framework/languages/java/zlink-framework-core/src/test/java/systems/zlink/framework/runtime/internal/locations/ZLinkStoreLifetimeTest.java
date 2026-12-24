package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;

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

    private Throwable failureOf(CompletionStage<?> call) {
        var observed = ZLinkStoreLifetime.afterFailure(failure, call).toCompletableFuture();
        return assertThrows(CompletionException.class, observed::join).getCause();
    }
}
