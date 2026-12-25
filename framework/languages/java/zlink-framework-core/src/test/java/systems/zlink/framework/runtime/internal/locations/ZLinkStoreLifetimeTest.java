package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;

class ZLinkStoreLifetimeTest {
    private final ZLinkStoreLifetime store = new ZLinkStoreLifetime(new Object());

    @Test
    void aCallAfterTheStopEndedTheStoreIsCancelled() {
        store.expire();
        var call =
                store.submit(() -> false, ignored -> CompletableFuture.completedFuture(null))
                        .toCompletableFuture();

        assertThrows(CancellationException.class, call::join);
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
}
