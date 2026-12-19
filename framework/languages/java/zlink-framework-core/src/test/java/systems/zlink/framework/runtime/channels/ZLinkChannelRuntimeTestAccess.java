package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkClientServerServerDescriptor;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkClassicFanoutLiveness;

import java.time.Instant;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongSupplier;

public final class ZLinkChannelRuntimeTestAccess {
    private ZLinkChannelRuntimeTestAccess() {}

    public static byte[] encodeClientServerHello(
            String channelName, String securityIdentity, int normalizedEffectiveMaxMessageBytes) {
        return ZLinkClientServerServiceWire.encodeHello(
                new ZLinkClientServerServiceWire.Hello(
                        channelName, securityIdentity, normalizedEffectiveMaxMessageBytes));
    }

    public static String requireClientServerAdmitChannel(byte[] bytes) {
        try (var head = Message.from(bytes)) {
            var control = ZLinkClientServerServiceWire.decode(List.of(head));
            if (!(control instanceof ZLinkClientServerServiceWire.Admit admit)) {
                throw new AssertionError("Expected ClientServer ADMIT but received " + control);
            }
            return admit.admission().channelName();
        }
    }

    public static boolean isClientServerHello(byte[] bytes) {
        try {
            return systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec.decode(
                                            java.nio.ByteBuffer.wrap(bytes))
                                    .kind()
                            == systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec
                                    .SERVICE
                    && systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec
                            .parseRecord(java.nio.ByteBuffer.wrap(bytes))
                            .hasHello();
        } catch (IllegalArgumentException failure) {
            return false;
        }
    }

    public static byte[] encodeClientServerAdmit(
            String channelName, String securityIdentity, int normalizedEffectiveMaxMessageBytes) {
        var descriptor =
                new ZLinkClientServerServerDescriptor(
                        channelName,
                        systems.zlink.contracts.core.RoutingId.from("fake-server"),
                        1,
                        1,
                        "inproc://profile",
                        100,
                        ZLinkFrameworkRuntimeState.SERVING,
                        securityIdentity,
                        "test-owner",
                        1,
                        Instant.EPOCH);
        return ZLinkClientServerServiceWire.encodeAdmit(
                descriptor, normalizedEffectiveMaxMessageBytes);
    }

    public static ScheduledExecutorService timeoutExecutor(ZLinkChannelRuntime runtime) {
        return runtime.timeoutExecutor;
    }

    public static ExecutorService infrastructureExecutor(ZLinkChannelRuntime runtime) {
        return runtime.infrastructureExecutor;
    }

    public static ZLinkChannelRuntime withInfrastructureExecutor(
            ZLinkChannelBackendAdapter backend,
            ZLinkBackendContext context,
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            ExecutorService infrastructureExecutor,
            LongSupplier requestNanoTime) {
        return new ZLinkChannelRuntime(
                backend,
                context,
                false,
                backendFactory,
                adapterOptions,
                registration,
                serializer,
                handlerFactory,
                eventDispatcher,
                (ignoredBackend, ignoredKey) ->
                        (ignoredSubmission, ignoredCleanup) ->
                                CompletableFuture.failedFuture(
                                        new IllegalStateException(
                                                "one-way admission factory is required")),
                requestNanoTime,
                null,
                null,
                infrastructureExecutor);
    }

    public static ZLinkBackendRouterSocket requireRouteRouter(
            ZLinkChannelRuntime runtime, String channelName) {
        return runtime.requireRouteRouter(channelName);
    }

    public static void awaitManualFanoutPublisher(ZLinkChannelRuntime runtime, String channelName)
            throws InterruptedException {
        var manualFanout = runtime.monitoringManualFanout();
        long deadline =
                System.nanoTime() + ZLinkClassicFanoutLiveness.DEFAULT_PUBLISHER_TIMEOUT.toNanos();
        do {
            if (manualFanout.publisherSnapshots(channelName).stream()
                    .anyMatch(ZLinkManualFanoutRuntime.PublisherSnapshot::ready)) {
                return;
            }
            Thread.sleep(10);
        } while (System.nanoTime() < deadline);
        throw new AssertionError("No ready manual fanout publisher for " + channelName);
    }
}
