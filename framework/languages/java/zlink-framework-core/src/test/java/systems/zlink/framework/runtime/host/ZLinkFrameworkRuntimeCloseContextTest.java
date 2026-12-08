package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepeatedTest;

import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;

final class ZLinkFrameworkRuntimeCloseContextTest {
    private static final long WAIT_SECONDS = 5;

    @RepeatedTest(20)
    void closeFromLaneFailsWithoutClosingRuntime() throws Exception {
        ZLinkFrameworkRuntime runtime = startRuntime();
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(WAIT_SECONDS, TimeUnit.SECONDS);
            var attemptedClose =
                    new ZLinkStateLane()
                            .runAsync(
                                    () -> {
                                        runtime.close();
                                        return null;
                                    });

            ExecutionException failure =
                    assertThrows(
                            ExecutionException.class,
                            () ->
                                    attemptedClose
                                            .toCompletableFuture()
                                            .get(WAIT_SECONDS, TimeUnit.SECONDS));
            assertInstanceOf(IllegalStateException.class, failure.getCause());
            assertTrue(runtime.isReady());
            runtime.status();
        } finally {
            runtime.closeAsync().toCompletableFuture().get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
    }

    private static ZLinkFrameworkRuntime startRuntime() {
        return ZLinkFrameworkRuntimeTestAccess.start(
                new DefaultZLinkFrameworkOptions(), new ZLinkJavaBackendAdapterFactory());
    }
}
