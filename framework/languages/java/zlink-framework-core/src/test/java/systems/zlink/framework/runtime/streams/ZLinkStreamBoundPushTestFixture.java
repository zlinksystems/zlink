package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.HashMap;
import java.util.Map;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executors;

/** A STREAM owner with bindings published explicitly by the test. */
public final class ZLinkStreamBoundPushTestFixture implements AutoCloseable {
    public final ZLinkStateLane lane = new ZLinkStateLane();
    public final ZLinkStreamRuntime runtime;
    public final ZLinkStreamBindingIndex index;
    public final ZLinkMessageFlowTracer flow;

    public ZLinkStreamBoundPushTestFixture() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("stream").bind("tcp://127.0.0.1:0");
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        var registration = options.registration();
        var handlers = ZLinkHandlerActivator.reflection();
        var backend = new ZLinkJavaBackendAdapterFactory();
        var adapterOptions = new ZLinkBackendAdapterOptions(Duration.ofSeconds(1));
        index = new ZLinkStreamBindingIndex(lane);
        flow =
                new ZLinkMessageFlowTracer(
                        registration.dispatchOptions(), handlers, registration.handlerExecutor());
        runtime =
                new ZLinkStreamRuntime(
                        backend,
                        adapterOptions,
                        registration,
                        Map.of(),
                        Map.of(),
                        new ZLinkJsonMessageSerializer(),
                        null,
                        handlers,
                        null,
                        executor -> flow,
                        backend.createChannelAdapter(adapterOptions).createContext(),
                        true,
                        (ignoredBackend, ignoredKey) ->
                                (ignoredSubmission, ignoredCleanup) ->
                                        CompletableFuture.failedFuture(
                                                new AssertionError("unexpected one-way admission")),
                        System::nanoTime,
                        Executors::newSingleThreadScheduledExecutor,
                        index,
                        new HashMap<>(),
                        ZLinkStreamRuntime::newReplyRetryExecutor);
    }

    @Override
    public void close() {
        runtime.closeAsync().toCompletableFuture().join();
    }
}
