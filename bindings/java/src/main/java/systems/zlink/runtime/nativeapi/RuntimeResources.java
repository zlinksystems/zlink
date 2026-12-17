/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.runtime.nativeapi;

import java.lang.foreign.Arena;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;

public final class RuntimeResources {
    private RuntimeResources() {}

    /** Concurrent callers share the native outcome, including its typed error. */
    public static void awaitClose(CompletableFuture<?> outcome) {
        try {
            outcome.join();
        } catch (CompletionException failure) {
            if (failure.getCause() instanceof RuntimeException cause)
                throw cause;
            if (failure.getCause() instanceof Error error)
                throw error;
            throw failure;
        }
    }

    public static void closeArena(Arena arena) {
        if (arena != null && arena.scope().isAlive()) {
            arena.close();
        }
    }
}
