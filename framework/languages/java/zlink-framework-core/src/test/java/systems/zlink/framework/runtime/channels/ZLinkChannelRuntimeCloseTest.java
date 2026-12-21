package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertSame;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.testkit.FakeZLinkBackendAdapterFactory;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;

final class ZLinkChannelRuntimeCloseTest {
    @Test
    void interruptedInfrastructureWaitStillClosesReceiveLoop() throws Exception {
        var failure = new InterruptedException("injected infrastructure wait interruption");
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("close-test").server().listen();
        var factory = new FakeZLinkBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(1));
        var backend = factory.createChannelAdapter(adapterOptions);
        var release = new CompletableFuture<Void>();
        try (var infrastructure =
                        new ThreadPoolExecutor(
                                1, 1, 0, TimeUnit.SECONDS, new LinkedBlockingQueue<>()) {
                            @Override
                            public boolean awaitTermination(long timeout, TimeUnit unit)
                                    throws InterruptedException {
                                if (release.complete(null)) {
                                    assertTrue(
                                            super.awaitTermination(timeout, unit),
                                            "infrastructure worker did not terminate");
                                    throw failure;
                                }
                                return super.awaitTermination(timeout, unit);
                            }
                        };
                var context = backend.createContext()) {
            var existingThreads = Thread.getAllStackTraces().keySet();
            try (var runtime =
                    ZLinkChannelRuntimeTestAccess.withInfrastructureExecutor(
                            backend,
                            context,
                            null,
                            null,
                            options.registration(),
                            new ZLinkJsonMessageSerializer(),
                            ZLinkHandlerActivator.services(),
                            null,
                            infrastructure,
                            System::nanoTime)) {
                try {
                    infrastructure.execute(release::join);
                    var thread =
                            Thread.getAllStackTraces().keySet().stream()
                                    .filter(candidate -> !existingThreads.contains(candidate))
                                    .filter(
                                            candidate ->
                                                    candidate
                                                            .getName()
                                                            .equals("zlink-java-channel-runtime"))
                                    .findFirst()
                                    .orElseThrow(
                                            () -> new AssertionError("receive loop did not start"));
                    assertTrue(thread.isAlive(), "receive loop did not start");
                    var closing =
                            runtime.closeAsync(System.nanoTime() + Duration.ofSeconds(30).toNanos())
                                    .toCompletableFuture();
                    var error =
                            assertThrows(
                                    ExecutionException.class,
                                    () -> closing.get(5, TimeUnit.SECONDS));
                    assertSame(failure, error.getCause());
                    assertTrue(
                            thread.join(Duration.ofSeconds(2)), "receive loop did not terminate");
                } finally {
                    release.complete(null);
                }
            }
        }
    }
}
