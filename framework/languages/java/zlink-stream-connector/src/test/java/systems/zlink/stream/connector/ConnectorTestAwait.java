package systems.zlink.stream.connector;

import java.util.concurrent.CompletionException;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

final class ConnectorTestAwait {
    /** Observation bound for one awaited race step; the race order itself is fixed by gates. */
    static final long WAIT_SECONDS = 10;

    private ConnectorTestAwait() {}

    static <T> T awaitCompletion(Future<T> future) throws Exception {
        return future.get(WAIT_SECONDS, TimeUnit.SECONDS);
    }

    static void await(ZLinkStreamLifecycleCall call) throws Exception {
        try {
            call.submit().toCompletableFuture().join();
        } catch (CompletionException error) {
            Throwable cause = error.getCause();
            if (cause instanceof Exception exception) {
                throw exception;
            }
            throw error;
        }
    }
}
