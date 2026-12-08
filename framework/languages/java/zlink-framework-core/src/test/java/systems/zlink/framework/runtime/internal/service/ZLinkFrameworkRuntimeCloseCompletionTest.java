package systems.zlink.framework.runtime.internal.service;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.RepeatedTest;

import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkFrameworkRuntimeCloseCompletionTest {
    @RepeatedTest(20)
    void closeFromCompletionCallbackFailsWithoutClosingRuntime() throws Exception {
        ZLinkFrameworkRuntime runtime =
                ZLinkFrameworkRuntimeTestAccess.start(
                        new DefaultZLinkFrameworkOptions(), new ZLinkJavaBackendAdapterFactory());
        var callbackFinished = new CompletableFuture<Void>();
        var closeFailure = new AtomicReference<Throwable>();
        try {
            ZLinkFrameworkRuntimeTestAccess.startupCompletion(runtime)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
            var callback =
                    new ZLinkServiceCompletionDispatcher.WorkItem() {
                        @Override
                        void dispatch() {
                            try {
                                runtime.close();
                            } catch (Throwable error) {
                                closeFailure.set(error);
                            } finally {
                                callbackFinished.complete(null);
                            }
                        }
                    };
            ZLinkServiceCompletionDispatcher.INSTANCE.register(callback);
            ZLinkServiceCompletionDispatcher.INSTANCE.post(callback);
            callbackFinished.get(5, TimeUnit.SECONDS);

            assertInstanceOf(IllegalStateException.class, closeFailure.get());
            assertTrue(runtime.isReady());
            runtime.status();
            runtime.close();
            assertEquals(ZLinkFrameworkRuntimeState.STOPPED, runtime.status().state());
        } finally {
            runtime.close();
        }
    }
}
