package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

final class ZLinkChannelRuntimeCloseTest {
    @Test
    void interruptedInfrastructureWaitStillClosesReceiveLoop() throws Exception {
        var failure = new InterruptedException("injected infrastructure wait interruption");
        var factory = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(1));
        var backend = factory.createChannelAdapter(adapterOptions);
        var entered = new CompletableFuture<Thread>();
        var release = new CountDownLatch(1);
        var router =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendRouterSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (proxy, method, args) -> {
                                    if (!method.getName().equals("waitForReadable")) {
                                        throw new AssertionError(method);
                                    }
                                    entered.complete(Thread.currentThread());
                                    try {
                                        release.await();
                                    } catch (InterruptedException interrupted) {
                                        Thread.currentThread().interrupt();
                                    }
                                    return false;
                                });
        try (var executor = Executors.newVirtualThreadPerTaskExecutor();
                var context = backend.createContext()) {
            var infrastructure =
                    (ExecutorService)
                            Proxy.newProxyInstance(
                                    ExecutorService.class.getClassLoader(),
                                    new Class<?>[] {ExecutorService.class},
                                    (proxy, method, args) -> {
                                        if (method.getName().equals("isTerminated")) return false;
                                        if (method.getName().equals("awaitTermination"))
                                            throw failure;
                                        try {
                                            return method.invoke(executor, args);
                                        } catch (InvocationTargetException error) {
                                            throw error.getCause();
                                        }
                                    });
            var runtime =
                    ZLinkChannelRuntimeTestAccess.withInfrastructureExecutor(
                            backend,
                            context,
                            null,
                            null,
                            new DefaultZLinkFrameworkOptions().registration(),
                            new ZLinkJsonMessageSerializer(),
                            ZLinkHandlerActivator.reflection(),
                            null,
                            infrastructure,
                            System::nanoTime);
            var field = ZLinkChannelRuntime.class.getDeclaredField("receiveLoops");
            field.setAccessible(true);
            var loops = (ZLinkChannelReceiveLoops) field.get(runtime);
            try {
                loops.startRequest(router, received -> {}, error -> {});
                var thread = entered.get(5, TimeUnit.SECONDS);
                var closing =
                        runtime.closeAsync(System.nanoTime() + Duration.ofSeconds(30).toNanos())
                                .toCompletableFuture();
                var error =
                        assertThrows(
                                ExecutionException.class, () -> closing.get(5, TimeUnit.SECONDS));
                assertSame(failure, error.getCause());
                assertTrue(thread.join(Duration.ofSeconds(2)), "receive loop did not terminate");
            } finally {
                release.countDown();
                loops.close();
                loops.awaitTermination();
            }
        }
    }
}
