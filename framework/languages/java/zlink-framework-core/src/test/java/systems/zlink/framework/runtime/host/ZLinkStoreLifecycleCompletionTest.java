package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertDoesNotThrow;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertTrue;

import static java.util.concurrent.TimeUnit.SECONDS;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadMissing;
import systems.zlink.framework.locations.etcd.EtcdTestServer;
import systems.zlink.framework.locations.etcd.ZLinkEtcdLocationStore;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.host.ZLinkFrameworkRuntimeBootstrap;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.util.Locale;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;

final class ZLinkStoreLifecycleCompletionTest {
    @Test
    void blockedActorFindDependentLeavesTheStoreConnectionFree() throws Exception {
        try (var etcd = EtcdTestServer.running();
                var store = new ZLinkEtcdLocationStore(etcd.options())) {
            var options = new DefaultZLinkFrameworkOptions();
            options.addLocationStore(store);
            options.addRouteMesh("lifecycle").listen("tcp://127.0.0.1:0").objects().server();
            try (var runtime =
                    ZLinkFrameworkRuntimeBootstrap.start(
                            options,
                            new ZLinkJavaBackendAdapterFactory(),
                            ZLinkHandlerActivator.reflection(),
                            new ZLinkRuntimeEventDispatcher())) {
                ZLinkHostServing.await(runtime);
                var actors = runtime.actorManager();
                assertTrue(actors.find("warmup").toCompletableFuture().get(5, SECONDS).isEmpty());

                var dependentThread = new CompletableFuture<String>();
                var releaseDependent = new CountDownLatch(1);
                try {
                    CompletionStage<Void> dependent;
                    // Hold the Store response until the application has registered its dependent.
                    try (var paused = etcd.pause()) {
                        dependent =
                                actors.find("missing")
                                        .thenAccept(
                                                result -> {
                                                    dependentThread.complete(
                                                            Thread.currentThread().getName());
                                                    try {
                                                        assertTrue(
                                                                releaseDependent.await(
                                                                        10, SECONDS));
                                                    } catch (InterruptedException failure) {
                                                        Thread.currentThread().interrupt();
                                                        throw new AssertionError(failure);
                                                    }
                                                    assertTrue(result.isEmpty());
                                                });
                    }

                    String thread = dependentThread.get(5, SECONDS);
                    var otherRead =
                            store.read(new ZLinkStoreKey("other-read"), () -> false)
                                    .toCompletableFuture();
                    assertAll(
                            () ->
                                    assertInstanceOf(
                                            ZLinkStoreReadMissing.class,
                                            assertDoesNotThrow(
                                                    () -> otherRead.get(2, SECONDS),
                                                    "the same Store client must read while the dependent waits")),
                            () -> {
                                String name = thread.toLowerCase(Locale.ROOT);
                                assertFalse(
                                        name.startsWith("grpc-") || name.contains("eventloop"),
                                        "dependent ran on " + thread);
                            });
                    releaseDependent.countDown();
                    dependent.toCompletableFuture().get(5, SECONDS);
                } finally {
                    releaseDependent.countDown();
                }
            }
        }
    }
}
