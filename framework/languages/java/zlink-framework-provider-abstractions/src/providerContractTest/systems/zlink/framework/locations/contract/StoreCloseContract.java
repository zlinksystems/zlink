package systems.zlink.framework.locations.contract;

import static org.junit.jupiter.api.Assertions.*;

import static systems.zlink.framework.locations.contract.LocationProviderContract.assertStoreFailure;
import static systems.zlink.framework.locations.contract.LocationProviderContract.await;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.function.Supplier;

final class StoreCloseContract {
    private static final long COMPLETION_RETURN_MILLIS = 750;

    @FunctionalInterface
    interface TransportClosed {
        void await() throws Exception;
    }

    private StoreCloseContract() {}

    // Location SPI §7:250–254.
    static void verify(
            boolean fromCompletion,
            AutoCloseable store,
            WriteResponseHold hold,
            Supplier<? extends CompletionStage<?>> write,
            Supplier<? extends CompletionStage<?>> read,
            Class<?> applied,
            TransportClosed transportClosed)
            throws Exception {
        CompletionStage<?> pending;
        CompletableFuture<Void> closing;
        try (hold) {
            pending = write.get();
            hold.awaitHeld();
            if (fromCompletion) {
                closing = pending.thenAccept(result -> close(store)).toCompletableFuture();
            } else {
                var operation = pending.toCompletableFuture();
                closing =
                        CompletableFuture.runAsync(
                                () -> {
                                    close(store);
                                    assertTrue(
                                            operation.isDone(),
                                            "Store close returned with an operation still pending");
                                },
                                Thread::startVirtualThread);
                try {
                    closing.get(COMPLETION_RETURN_MILLIS, TimeUnit.MILLISECONDS);
                } catch (TimeoutException stillClosing) {
                    // Release the response after observing close with the write held.
                }
            }
        }
        if (fromCompletion) {
            closing.get(COMPLETION_RETURN_MILLIS, TimeUnit.MILLISECONDS);
        } else {
            await(closing);
        }
        try {
            assertInstanceOf(applied, await(pending));
        } catch (ExecutionException failure) {
            if (fromCompletion || !isDeadlineFailure(hold, failure.getCause())) throw failure;
        }
        Throwable failure;
        try {
            var rejected = read.get();
            failure = assertThrows(ExecutionException.class, () -> await(rejected)).getCause();
        } catch (RuntimeException rejected) {
            failure = rejected;
        }
        assertStoreFailure(failure);
        transportClosed.await();
    }

    private static boolean isDeadlineFailure(WriteResponseHold hold, Throwable failure) {
        for (var cause = failure; cause != null; cause = cause.getCause()) {
            if (hold.isDeadlineFailure(cause)) return true;
        }
        return false;
    }

    static void closeFixture(AutoCloseable fixture) throws Exception {
        await(startClose(fixture));
    }

    private static CompletableFuture<Void> startClose(AutoCloseable resource) {
        return CompletableFuture.runAsync(() -> close(resource), Thread::startVirtualThread);
    }

    private static void close(AutoCloseable resource) {
        try {
            resource.close();
        } catch (Exception failure) {
            throw new CompletionException(failure);
        }
    }
}
