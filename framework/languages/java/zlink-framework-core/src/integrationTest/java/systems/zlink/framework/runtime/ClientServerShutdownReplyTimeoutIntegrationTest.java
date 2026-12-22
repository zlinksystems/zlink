package systems.zlink.framework.runtime;

import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.monitoring.ZLinkListenerKind;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationResult;

import java.net.URI;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

final class ClientServerShutdownReplyTimeoutIntegrationTest {
    private static final int REQUEST_COUNT = 16;
    private static final Duration DRAIN_DEADLINE = Duration.ofMillis(200);
    private static final Duration MAX_SHUTDOWN_WAIT = Duration.ofMillis(2200);

    public record EchoRequest(String value) {}

    public record HeldRequest(int index) {}

    public static final class EchoHandler implements ZLinkRequestHandler<EchoRequest, String> {
        @Override
        public CompletionStage<String> handle(EchoRequest request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request.value());
        }
    }

    public static final class HeldHandler implements ZLinkRequestHandler<HeldRequest, String> {
        static final AtomicReference<CountDownLatch> RECEIVED =
                new AtomicReference<>(new CountDownLatch(1));
        static final AtomicReference<CompletableFuture<String>> RELEASE =
                new AtomicReference<>(new CompletableFuture<>());

        static void reset() {
            RECEIVED.set(new CountDownLatch(1));
            RELEASE.set(new CompletableFuture<>());
        }

        static void release() {
            RELEASE.get().complete("ok");
        }

        @Override
        public CompletionStage<String> handle(HeldRequest request, ZLinkMessageContext context) {
            RECEIVED.get().countDown();
            return RELEASE.get();
        }
    }

    @Test
    void disconnectedClientWithBackloggedRepliesStopsWithinDrainDeadlinePlusMargin()
            throws Exception {
        HeldHandler.reset();
        DefaultZLinkFrameworkOptions serverOptions = new DefaultZLinkFrameworkOptions();
        URI uri = URI.create("tcp://127.0.0.1:0");
        var channel =
                serverOptions
                        .addClientServerChannel("orders")
                        .server()
                        .setBindHost(uri.getHost())
                        .listen(uri.getPort());
        channel.addRequestHandler(EchoHandler.class, EchoRequest.class, String.class);
        channel.addRequestHandler(HeldHandler.class, HeldRequest.class, String.class);

        ZLinkFrameworkRuntime server =
                RuntimeTestSupport.startFramework(
                        serverOptions, new ZLinkJavaBackendAdapterFactory());
        try {
            String endpoint =
                    server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "orders").endpoint();
            DefaultZLinkFrameworkOptions clientOptions = new DefaultZLinkFrameworkOptions();
            clientOptions.addClientServerChannel("orders").client().connect(endpoint);
            ZLinkFrameworkRuntime client =
                    RuntimeTestSupport.startFramework(
                            clientOptions, new ZLinkJavaBackendAdapterFactory());
            List<CompletableFuture<String>> inFlight = new ArrayList<>(REQUEST_COUNT);
            try {
                client.client()
                        .requestToChannel("orders", new EchoRequest("ready"))
                        .submit(String.class)
                        .toCompletableFuture()
                        .get(5, TimeUnit.SECONDS);

                for (int i = 0; i < REQUEST_COUNT; i++) {
                    inFlight.add(
                            client.client()
                                    .requestToChannel("orders", new HeldRequest(i))
                                    .submit(String.class)
                                    .toCompletableFuture());
                }
                assertTrue(HeldHandler.RECEIVED.get().await(5, TimeUnit.SECONDS));
            } finally {
                CompletableFuture.runAsync(client::close).get(5, TimeUnit.SECONDS);
            }

            // Allow TCP FIN / disconnect notification to reach the server ROUTER socket.
            Thread.sleep(100);

            long startedNanos = System.nanoTime();
            CompletableFuture<ZLinkFrameworkTerminationResult> shutdown =
                    server.shutdown(DRAIN_DEADLINE).toCompletableFuture();
            // Let beginDrain lower ROUTER SNDTIMEO before releasing held handlers.
            Thread.sleep(20);
            HeldHandler.release();

            shutdown.get(MAX_SHUTDOWN_WAIT.toMillis(), TimeUnit.MILLISECONDS);
            long elapsedMillis = TimeUnit.NANOSECONDS.toMillis(System.nanoTime() - startedNanos);
            assertTrue(
                    elapsedMillis <= MAX_SHUTDOWN_WAIT.toMillis(),
                    "shutdown exceeded drain deadline + margin: " + elapsedMillis + " ms");
        } finally {
            HeldHandler.release();
            CompletableFuture.runAsync(server::close).get(5, TimeUnit.SECONDS);
        }
    }
}
