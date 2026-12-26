package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.runtime.mesh.ZLinkMeshNodesRuntime;

import java.lang.reflect.Proxy;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicLong;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class ZLinkJavaRawMeshNodeCloseLingerTest {
    @Test
    void closeLingerFloorsSubMillisecondToZeroAndCapsAtOneSecond() {
        assertEquals(Duration.ZERO, ZLinkMeshNodesRuntime.closeLinger(-1L));
        assertEquals(Duration.ZERO, ZLinkMeshNodesRuntime.closeLinger(0L));
        assertEquals(Duration.ZERO, ZLinkMeshNodesRuntime.closeLinger(999_999L));
        assertEquals(Duration.ofMillis(1), ZLinkMeshNodesRuntime.closeLinger(1_000_000L));
        assertEquals(Duration.ofMillis(450), ZLinkMeshNodesRuntime.closeLinger(450_900_000L));
        assertEquals(Duration.ofMillis(1000), ZLinkMeshNodesRuntime.closeLinger(1_000_000_000L));
        assertEquals(Duration.ofMillis(1000), ZLinkMeshNodesRuntime.closeLinger(5_000_000_000L));
        assertEquals(
                Duration.ZERO,
                ZLinkMeshNodesRuntime.closeLinger(false, false, deadline(5_000_000_000L)));
        assertEquals(
                Duration.ZERO,
                ZLinkMeshNodesRuntime.closeLinger(true, true, deadline(5_000_000_000L)));
        assertEquals(Duration.ZERO, ZLinkMeshNodesRuntime.closeLinger(true, false, null));
    }

    @Test
    void frameworkRuntimeMeshCloseLingerPolicyCoversNormalForcedExpiredAndDirectClose()
            throws Exception {
        // Direct close (not draining) passes a supplier returning ZERO.
        var directLinger = new AtomicReference<Duration>();
        try (var host = startRuntimeWithLingerSpy(directLinger, null)) {
            assertEquals(Duration.ZERO, ZLinkFrameworkRuntimeTestAccess.meshCloseLinger(host));
        }
        assertEquals(Duration.ZERO, directLinger.get());

        // Normal shutdown: verify cap (1000ms), partial remaining, <1ms, expired, and forced stop
        // directly against ZLinkFrameworkRuntime.meshCloseLinger().
        var shutdownLinger = new AtomicReference<Duration>();
        var capturedSupplier = new AtomicReference<Supplier<Duration>>();
        var runtimeRef = new AtomicReference<ZLinkFrameworkRuntime>();
        var host =
                startRuntimeWithLingerSpy(
                        shutdownLinger,
                        (supplier) -> {
                            capturedSupplier.set(supplier);
                            var runtime = runtimeRef.get();
                            // Still inside real shutdown() with hostStop.draining() == true.
                            var original =
                                    ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                            runtime, deadline(Duration.ofSeconds(5).toNanos()));
                            try {
                                assertEquals(Duration.ofMillis(1000), supplier.get());
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, deadline(450_900_000L));
                                assertEquals(Duration.ofMillis(450), supplier.get());
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, deadline(999_999L));
                                assertEquals(Duration.ZERO, supplier.get());
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, deadline(0L));
                                assertEquals(Duration.ZERO, supplier.get());
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, deadline(-Duration.ofSeconds(1).toNanos()));
                                assertEquals(Duration.ZERO, supplier.get());
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, deadline(Duration.ofSeconds(5).toNanos()));
                                ZLinkFrameworkRuntimeTestAccess.forceStopForTest(runtime);
                                assertEquals(Duration.ZERO, supplier.get());
                            } finally {
                                ZLinkFrameworkRuntimeTestAccess.replaceStopDeadline(
                                        runtime, original);
                            }
                        });
        runtimeRef.set(host);
        host.shutdown(Duration.ofSeconds(5)).toCompletableFuture().get(5, TimeUnit.SECONDS);
        assertEquals(Duration.ofMillis(1000), shutdownLinger.get());
    }

    @Test
    void runningRouterSocketUsesZeroLingerAndStartupFailureClosesWithZeroLinger() {
        var spy = new SpyRouterSupport(true);
        try (var context = Zlink.createContext()) {
            try {
                var port =
                        new ZLinkJavaRawServicePort(
                                spy.wrapContext(context),
                                new ZLinkStateLane(),
                                (socket, observesRoutes) ->
                                        new ZLinkJavaSocketReceivePoller(
                                                spy.unwrap(socket), true, observesRoutes));
                var node =
                        new ZLinkJavaRawMeshNode(
                                "mesh",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofSeconds(5),
                                Duration.ofSeconds(15),
                                port,
                                Runnable::run,
                                null,
                                null,
                                null,
                                Map.of(),
                                ZLinkServiceTopologyRegistry::new,
                                null,
                                null);
                node.setRoutingId(RoutingId.from("linger-fail-node"));
                node.setBind("inproc://linger-fail-" + System.nanoTime());
                assertThrows(IllegalStateException.class, node::start);
                assertEquals(List.of(Duration.ZERO), spy.lingerAtBind);
                assertEquals(List.of(Duration.ZERO), spy.lingerAtClose);
                assertEquals(1, spy.closeCount.get());
            } finally {
                spy.closeRemaining();
            }
        }
    }

    @Test
    void normalShutdownSetsMinOfOneSecondAndRemainingDeadlineWithoutPerPeerDisconnect() {
        assertCloseLingerCase(deadline(Duration.ofSeconds(5).toNanos()), Duration.ofMillis(1000));
        assertCloseLingerCase(deadline(Duration.ofMillis(450).toNanos()), Duration.ofMillis(450));
        assertCloseLingerCase(deadline(500_000L), Duration.ZERO);
        assertCloseLingerCase(deadline(0L), Duration.ZERO);
        assertCloseLingerCase(deadline(-Duration.ofSeconds(1).toNanos()), Duration.ZERO);
    }

    @Test
    void forcedStopAndDirectCloseSetZeroLingerWithoutPerPeerDisconnect() {
        var spy = new SpyRouterSupport(false);
        try (var context = Zlink.createContext()) {
            try {
                Fixture f = openFixture(context, spy);
                f.node.setCloseLingerSupplier(() -> Duration.ZERO);
                long intentId = f.node.connectPeer(f.endpoint + "-peer", RoutingId.from("peer-1"));
                assertTrue(intentId > 0);
                f.node.removePeerConnectionWithoutDisconnect(intentId);
                f.node.close();
                assertEquals(0, spy.disconnectCount.get());
                assertEquals(List.of(Duration.ZERO), spy.lingerAtClose);
                assertEquals(1, spy.closeCount.get());
            } finally {
                spy.closeRemaining();
            }
        }
    }

    private static void assertCloseLingerCase(ZLinkDrainDeadline deadline, Duration expected) {
        var spy = new SpyRouterSupport(false);
        try (var context = Zlink.createContext()) {
            try {
                Fixture f = openFixture(context, spy);
                Supplier<Duration> supplier =
                        () -> ZLinkMeshNodesRuntime.closeLinger(deadline.remainingNanos());
                f.node.setCloseLingerSupplier(supplier);
                long intentId = f.node.connectPeer(f.endpoint + "-peer", RoutingId.from("peer-1"));
                assertTrue(intentId > 0);
                // Mirrors auto-connect shutdown: remove intent without per-peer router disconnect.
                f.node.removePeerConnectionWithoutDisconnect(intentId);
                f.node.close();
                assertEquals(0, spy.disconnectCount.get());
                assertEquals(List.of(expected), spy.lingerAtClose);
                assertEquals(1, spy.closeCount.get());
            } finally {
                spy.closeRemaining();
            }
        }
    }

    private static ZLinkFrameworkRuntime startRuntimeWithLingerSpy(
            AtomicReference<Duration> observedAtClose,
            java.util.function.Consumer<Supplier<Duration>> onClose) {
        var options = new DefaultZLinkFrameworkOptions();
        var mesh = options.addRouteMesh("mesh");
        mesh.setRoutingId(RoutingId.from("linger-policy-" + System.nanoTime()));
        mesh.listen("tcp://127.0.0.1:0");
        var provider =
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(),
                        node -> {
                            var supplierRef = new AtomicReference<Supplier<Duration>>();
                            return (ZLinkInternalMeshNode)
                                    Proxy.newProxyInstance(
                                            ZLinkInternalMeshNode.class.getClassLoader(),
                                            new Class<?>[] {ZLinkInternalMeshNode.class},
                                            (proxy, method, args) -> {
                                                if ("setCloseLingerSupplier"
                                                        .equals(method.getName())) {
                                                    @SuppressWarnings("unchecked")
                                                    Supplier<Duration> supplier =
                                                            (Supplier<Duration>) args[0];
                                                    supplierRef.set(supplier);
                                                    return method.invoke(node, args);
                                                }
                                                if ("close".equals(method.getName())) {
                                                    Supplier<Duration> supplier = supplierRef.get();
                                                    if (supplier != null) {
                                                        observedAtClose.set(supplier.get());
                                                        if (onClose != null) {
                                                            onClose.accept(supplier);
                                                        }
                                                    }
                                                    return method.invoke(node, args);
                                                }
                                                return method.invoke(node, args);
                                            });
                        });
        return ZLinkFrameworkRuntimeTestAccess.startHostWithConstruction(
                options,
                provider,
                systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
                        .reflection(),
                null,
                new ZLinkFrameworkRuntimeTestAccess.Construction());
    }

    private record Fixture(ZLinkJavaRawMeshNode node, String endpoint) {}

    private static Fixture openFixture(Context context, SpyRouterSupport spy) {
        var port =
                new ZLinkJavaRawServicePort(
                        spy.wrapContext(context),
                        new ZLinkStateLane(),
                        (socket, observesRoutes) ->
                                new ZLinkJavaSocketReceivePoller(
                                        spy.unwrap(socket), true, observesRoutes));
        RoutingId localRid = RoutingId.from("linger-node-" + System.nanoTime());
        RouterSocket router = port.openRouter(localRid, true);
        router.options().linger(Duration.ZERO);
        String endpoint = "inproc://mesh-linger-" + System.nanoTime();
        router.bind(endpoint);
        var descriptor =
                new ZLinkServiceNodeDescriptor(
                        "mesh",
                        localRid,
                        1,
                        1,
                        endpoint,
                        List.of(),
                        ZLinkServiceNodeDescriptor.State.SERVING,
                        "default",
                        1,
                        List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                        ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                        1,
                        1,
                        0,
                        0,
                        0);
        var topology = new ZLinkServiceTopologyRegistry(descriptor);
        var node =
                new ZLinkJavaRawMeshNode(
                        "mesh",
                        System::currentTimeMillis,
                        System::nanoTime,
                        Duration.ofSeconds(5),
                        Duration.ofSeconds(15),
                        port,
                        Runnable::run,
                        router,
                        descriptor,
                        topology,
                        Map.of(),
                        ZLinkServiceTopologyRegistry::new,
                        null,
                        null);
        node.setRoutingId(localRid);
        return new Fixture(node, endpoint);
    }

    private static ZLinkDrainDeadline deadline(long remainingNanos) {
        var now = new AtomicLong(0L);
        return new ZLinkDrainDeadline(Instant.EPOCH, remainingNanos, now::get);
    }

    private static final class SpyRouterSupport {
        final boolean failBind;
        final List<Duration> lingerAtBind = new CopyOnWriteArrayList<>();
        final List<Duration> lingerAtClose = new CopyOnWriteArrayList<>();
        final AtomicInteger disconnectCount = new AtomicInteger();
        final AtomicInteger closeCount = new AtomicInteger();
        final Map<RouterSocket, RouterSocket> delegates = new java.util.IdentityHashMap<>();

        SpyRouterSupport(boolean failBind) {
            this.failBind = failBind;
        }

        RouterSocket unwrap(RouterSocket proxy) {
            return delegates.getOrDefault(proxy, proxy);
        }

        void closeRemaining() {
            delegates
                    .values()
                    .forEach(
                            socket -> {
                                try {
                                    socket.options().linger(Duration.ZERO);
                                    socket.close();
                                } catch (RuntimeException ignored) {
                                }
                            });
        }

        Context wrapContext(Context delegate) {
            return (Context)
                    Proxy.newProxyInstance(
                            Context.class.getClassLoader(),
                            new Class<?>[] {Context.class},
                            (proxy, method, args) -> {
                                if ("createRouterSocket".equals(method.getName())) {
                                    return wrapRouter(delegate.createRouterSocket());
                                }
                                return method.invoke(delegate, args);
                            });
        }

        private RouterSocket wrapRouter(RouterSocket delegate) {
            RouterSocket wrapped =
                    (RouterSocket)
                            Proxy.newProxyInstance(
                                    RouterSocket.class.getClassLoader(),
                                    new Class<?>[] {RouterSocket.class},
                                    (proxy, method, args) ->
                                            switch (method.getName()) {
                                                case "bind" -> {
                                                    lingerAtBind.add(delegate.options().linger());
                                                    if (failBind) {
                                                        throw new IllegalStateException(
                                                                "injected bind failure");
                                                    }
                                                    yield method.invoke(delegate, args);
                                                }
                                                case "disconnect" -> {
                                                    disconnectCount.incrementAndGet();
                                                    yield method.invoke(delegate, args);
                                                }
                                                case "close" -> {
                                                    lingerAtClose.add(delegate.options().linger());
                                                    closeCount.incrementAndGet();
                                                    yield method.invoke(delegate, args);
                                                }
                                                case "hashCode" -> System.identityHashCode(proxy);
                                                case "equals" -> proxy == args[0];
                                                default -> method.invoke(delegate, args);
                                            });
            delegates.put(wrapped, delegate);
            return wrapped;
        }
    }
}
