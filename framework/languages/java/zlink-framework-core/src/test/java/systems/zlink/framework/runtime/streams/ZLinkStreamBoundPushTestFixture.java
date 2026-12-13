package systems.zlink.framework.runtime.streams;

import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.Map;

/** A STREAM owner with bindings published explicitly by the test. */
public final class ZLinkStreamBoundPushTestFixture implements AutoCloseable {
    public final ZLinkStreamRuntime runtime;
    public final ZLinkStreamBindingIndex index;
    public final ZLinkMessageFlowTracer flow;

    public ZLinkStreamBoundPushTestFixture() {
        var options = new DefaultZLinkFrameworkOptions();
        options.addStreamNode("stream").bind("tcp://127.0.0.1:0");
        options.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.ERRORS);
        runtime =
                new ZLinkStreamRuntime(
                        new ZLinkJavaBackendAdapterFactory(),
                        new ZLinkBackendAdapterOptions(Duration.ofSeconds(1)),
                        options.registration(),
                        Map.of(),
                        new ZLinkJsonMessageSerializer(),
                        null,
                        ZLinkHandlerActivator.reflection());
        index = runtimeField("bindingIndex", ZLinkStreamBindingIndex.class);
        flow = runtimeField("flow", ZLinkMessageFlowTracer.class);
    }

    private <T> T runtimeField(String name, Class<T> type) {
        try {
            var field = ZLinkStreamRuntime.class.getDeclaredField(name);
            field.setAccessible(true);
            return type.cast(field.get(runtime));
        } catch (ReflectiveOperationException failure) {
            throw new AssertionError(failure);
        }
    }

    @Override
    public void close() {
        runtime.closeAsync().toCompletableFuture().join();
    }
}
