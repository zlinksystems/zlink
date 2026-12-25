package systems.zlink.framework.runtime.channels;

import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.service.ZLinkClassicFanoutLiveness;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.ScheduledExecutorService;
import java.util.function.LongSupplier;

public final class ZLinkChannelRuntimeTestAccess {
    private ZLinkChannelRuntimeTestAccess() {}

    public static ScheduledExecutorService timeoutExecutor(ZLinkChannelRuntime runtime) {
        return runtime.timeoutExecutor;
    }

    /** The lane that outgoing operations share with the socket registry. */
    public static ZLinkStateLane operationLane(ZLinkChannelRuntime runtime) {
        return runtime.sockets.operationLane();
    }

    /** Whether a reply of this ClientServer Server waits for send space. */
    public static boolean repliesWait(ZLinkChannelRuntime runtime, String channelName) {
        var server = runtime.sockets.clientServerServerState(channelName);
        return server != null && server.replies().hasWaiting();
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
