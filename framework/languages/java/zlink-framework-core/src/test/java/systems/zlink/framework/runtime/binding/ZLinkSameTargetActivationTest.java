package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.reflect.Proxy;
import java.util.ArrayList;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;

final class ZLinkSameTargetActivationTest {
    @Test
    void duplicateDuringInitializationUsesOnlyTheSourceIncarnationAndOperation() throws Exception {
        var ready = new CompletableFuture<Void>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room", (id, generation) -> backendSpot(generation), (type, route, spot) -> ready);
        var scheduled = new java.util.ArrayList<Integer>();
        var released = new java.util.concurrent.atomic.AtomicInteger();
        try {
            var first = submitDuringActivation(registry, "a", 1, 7, 1, scheduled, released);
            var duplicate = submitDuringActivation(registry, "a", 1, 7, 2, scheduled, released);
            assertTrue(duplicate.toCompletableFuture().isDone());
            assertEquals(1, released.get());
            var next = submitDuringActivation(registry, "a", 1, 8, 3, scheduled, released);
            var otherGeneration =
                    submitDuringActivation(registry, "a", 2, 7, 4, scheduled, released);
            var otherSource = submitDuringActivation(registry, "b", 1, 7, 5, scheduled, released);
            assertTrue(scheduled.isEmpty());
            ready.complete(null);
            CompletableFuture.allOf(
                            first.toCompletableFuture(),
                            next.toCompletableFuture(),
                            otherGeneration.toCompletableFuture(),
                            otherSource.toCompletableFuture())
                    .get(3, TimeUnit.SECONDS);
            assertEquals(java.util.List.of(1, 3, 4, 5), scheduled);
            submitDuringActivation(registry, "a", 1, 7, 6, scheduled, released)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals(java.util.List.of(1, 3, 4, 5, 6), scheduled);
            assertEquals(6, released.get());
        } finally {
            registry.closeAll();
        }
    }

    private static CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> submitDuringActivation(
            ZLinkJavaInstanceSpotRegistry registry,
            String source,
            long generation,
            long operation,
            int payload,
            java.util.List<Integer> scheduled,
            java.util.concurrent.atomic.AtomicInteger released) {
        var rid = RoutingId.from(source);
        var message =
                new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                        new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                route().targetNodeRid(),
                                1,
                                "spot",
                                "mesh",
                                "room",
                                "1",
                                Long.MAX_VALUE),
                        true,
                        generation,
                        rid,
                        null,
                        false,
                        1,
                        operation,
                        null);
        var received =
                new systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived(
                        systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult
                                .OK,
                        java.util.Optional.of(rid),
                        java.util.Optional.empty(),
                        java.util.Optional.empty(),
                        zlink.framework.service.v1.ServiceWireV1.MetadataFrame.getDefaultInstance(),
                        null,
                        java.util.List.of(
                                systems.zlink.contracts.messaging.Message.from(
                                        new byte[] {(byte) payload})),
                        null,
                        released::incrementAndGet,
                        "application/json");
        received.retainActivationMessage(message);
        return registry.activate(
                "spot",
                "room",
                Long.MAX_VALUE,
                () -> CompletableFuture.completedFuture(route()),
                (spot, admission) -> {
                    scheduled.add(payload);
                    admission.complete(null);
                    received.close();
                    return CompletableFuture.completedFuture(null);
                },
                1L,
                false,
                received);
    }

    @Test
    void activationMetricsFollowTheBarrierAndExcludeReadyMessages() throws Exception {
        var ready = new CompletableFuture<Void>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(
                        new ZLinkStateLane(Runnable::run), Runnable::run, "metrics-mesh");
        registry.register(
                "room", (id, generation) -> backendSpot(generation), (type, route, spot) -> ready);
        try (var metrics =
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetricProbe
                        .install()) {
            var tags = java.util.Map.of("mesh_name", "metrics-mesh", "instance_spot_type", "room");
            var first =
                    registry.activate(
                            "spot",
                            "room",
                            route(),
                            Long.MAX_VALUE,
                            (spot, admission) -> CompletableFuture.completedFuture(null),
                            128L);
            assertEquals(1, metrics.observable("zlink.instance_spot.pending.messages", tags));
            assertEquals(128, metrics.observable("zlink.instance_spot.pending.bytes", tags));
            assertEquals(0, metrics.count("zlink.instance_spot.activations"));
            ready.complete(null);
            first.toCompletableFuture().join();
            assertEquals(0, metrics.observable("zlink.instance_spot.pending.messages", tags));
            assertEquals(0, metrics.observable("zlink.instance_spot.pending.bytes", tags));
            assertEquals(
                    "ready", metrics.only("zlink.instance_spot.activations").tags().get("outcome"));
            assertEquals(1, metrics.count("zlink.instance_spot.activation.duration"));
            registry.activate("spot", "room", route()).toCompletableFuture().join();
            assertEquals(1, metrics.count("zlink.instance_spot.activations"));
            metrics.assertContractLabels();
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void coldFactoryAndHookRunOutsideIngressLane() throws Exception {
        var ingressThread = Thread.currentThread();
        var factoryThread = new CompletableFuture<Thread>();
        var hookThread = new CompletableFuture<Thread>();
        var admissionThread = new CompletableFuture<Thread>();
        var lane = new ZLinkStateLane(Runnable::run);
        try (var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "activation-thread")) {
            var registry = new ZLinkJavaInstanceSpotRegistry(lane, owner::executeApplication);
            registry.register(
                    "room",
                    (id, generation) -> {
                        factoryThread.complete(Thread.currentThread());
                        return backendSpot(generation);
                    },
                    (type, route, spot) -> {
                        hookThread.complete(Thread.currentThread());
                        return CompletableFuture.completedFuture(null);
                    });
            CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> activation =
                    registry.activate(
                            "spot",
                            "room",
                            Long.MAX_VALUE,
                            () -> CompletableFuture.completedFuture(route()),
                            (spot, admission) -> {
                                admissionThread.complete(Thread.currentThread());
                                return CompletableFuture.completedFuture(null);
                            });
            activation.toCompletableFuture().get(2, TimeUnit.SECONDS);
            assertNotSame(ingressThread, factoryThread.join(), "factory ran on the ingress thread");
            assertNotSame(ingressThread, hookThread.join(), "hook ran on the ingress thread");
            assertNotSame(
                    ingressThread, admissionThread.join(), "admission ran on the ingress thread");
            registry.closeAll();
        }
    }

    @Test
    void ingressArrivalOrderSurvivesOutOfOrderActivationAdmission() throws Exception {
        var ready = new CompletableFuture<Void>();
        var scheduled = new ConcurrentLinkedDeque<Runnable>();
        var firstScheduled = new CompletableFuture<Void>();
        var admitted = new CopyOnWriteArrayList<Long>();
        var failures = new CopyOnWriteArrayList<Throwable>();
        var receivedAll = new CountDownLatch(3);
        var targetRid = RoutingId.from("fifo-target");
        try (var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "fifo")) {
            owner.setRoutingId(targetRid);
            var target = (ZLinkJavaRawSpotNode) owner.spotNode();
            var observedAuthority =
                    new systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing(
                            java.time.Instant.now());
            target.setInstanceSpotActivationValidator(
                    envelope -> CompletableFuture.completedFuture(observedAuthority));
            target.registerInstanceSpotType(
                    "room",
                    new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                        @Override
                        public <T> CompletionStage<T> admit(Supplier<CompletionStage<T>> work) {
                            var result = new CompletableFuture<T>();
                            scheduled.addLast(
                                    () ->
                                            work.get()
                                                    .whenComplete(
                                                            (value, failure) -> {
                                                                if (failure == null)
                                                                    result.complete(value);
                                                                else
                                                                    result.completeExceptionally(
                                                                            failure);
                                                            }));
                            firstScheduled.complete(null);
                            return result;
                        }

                        @Override
                        public CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
                                ZLinkInstanceActivationRequest envelope,
                                ZLinkAuthorityReadResult authority) {
                            assertSame(observedAuthority, authority);
                            return CompletableFuture.completedFuture(
                                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                            targetRid, 1, "spot", 1, "owner", 1, 1, "version"));
                        }

                        @Override
                        public CompletionStage<Void> activate(
                                String type,
                                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                ZLinkBackendSpot spot) {
                            spot.onDispatchEvent(
                                    new ZLinkInternalAsyncSpotDispatchHandler() {
                                        @Override
                                        public CompletionStage<Void> handleAsync(
                                                ZLinkBackendSpotDispatchInfo info) {
                                            return CompletableFuture.completedFuture(null);
                                        }

                                        @Override
                                        public CompletionStage<Void> handleRoute(
                                                ZLinkBackendReceived received,
                                                CompletableFuture<Void> admission) {
                                            admitted.add(
                                                    received.activationMessage()
                                                            .orElseThrow()
                                                            .operationLow());
                                            admission.complete(null);
                                            received.close();
                                            receivedAll.countDown();
                                            return CompletableFuture.completedFuture(null);
                                        }
                                    });
                            return ready;
                        }
                    });
            for (long operation = 1; operation <= 3; operation++) {
                var header =
                        new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                        targetRid, 1, "spot", "fifo", "room", "1", Long.MAX_VALUE),
                                true,
                                1,
                                targetRid,
                                null,
                                false,
                                1571,
                                operation,
                                null);
                assertTrue(
                        target.enqueueRemoteInstanceSpot(
                                targetRid,
                                header,
                                MetadataFrame.getDefaultInstance(),
                                List.of(Message.from(new byte[] {1})),
                                null,
                                reply -> reply.forEach(Message::close),
                                failures::add));
            }
            firstScheduled.get(2, TimeUnit.SECONDS);
            scheduled.removeFirst().run();
            Runnable next;
            while ((next = scheduled.pollLast()) != null) next.run();
            assertTrue(admitted.isEmpty());
            ready.complete(null);
            assertTrue(receivedAll.await(2, TimeUnit.SECONDS));
            assertEquals(List.of(), failures);
            assertEquals(List.of(1L, 2L, 3L), admitted);
        }
    }

    @Test
    void pendingOperationsEnterTheQueueInTargetArrivalOrder() {
        var ready = new CompletableFuture<Void>();
        var created = new AtomicInteger();
        var admitted = new ArrayList<Integer>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> {
                    created.incrementAndGet();
                    return backendSpot(generation);
                },
                (type, route, spot) -> ready);
        var event =
                registry.activate(
                        "spot",
                        "room",
                        route(),
                        Long.MAX_VALUE,
                        (spot, admission) -> {
                            admitted.add(1);
                            return CompletableFuture.completedFuture(null);
                        });
        var request =
                registry.activate(
                        "spot",
                        "room",
                        route(),
                        Long.MAX_VALUE,
                        (spot, admission) -> {
                            admitted.add(2);
                            return CompletableFuture.completedFuture(null);
                        });
        var later =
                registry.activate(
                        "spot",
                        "room",
                        route(),
                        Long.MAX_VALUE,
                        (spot, admission) -> {
                            admitted.add(3);
                            return CompletableFuture.completedFuture(null);
                        });
        assertTrue(admitted.isEmpty());
        ready.complete(null);
        assertSame(
                event.toCompletableFuture().join().spot(),
                request.toCompletableFuture().join().spot());
        assertSame(
                event.toCompletableFuture().join().spot(),
                later.toCompletableFuture().join().spot());
        assertEquals(1, created.get());
        assertEquals(List.of(1, 2, 3), admitted);
        registry.closeAll();
    }

    @Test
    void shutdownWaitsForEarlierOperationWithoutDelayingReadyJoin() throws Exception {
        var firstTerminal = new CompletableFuture<Void>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register("room", (id, generation) -> backendSpot(generation));
        var first =
                registry.activate(
                        "spot",
                        "room",
                        route(),
                        Long.MAX_VALUE,
                        (spot, admission) -> firstTerminal);
        var joined = registry.activate("spot", "room", route()).toCompletableFuture();
        assertTrue(joined.isDone(), "Ready join waited for the earlier Store terminal");
        var terminals = registry.terminals().toCompletableFuture();
        assertFalse(terminals.isDone(), "shutdown did not wait for the earlier Store terminal");
        firstTerminal.complete(null);
        terminals.get(2, TimeUnit.SECONDS);
        registry.closeAll();
        assertSame(first.toCompletableFuture().join().spot(), joined.join().spot());
    }

    @Test
    void readyJoinPublishesRegistryReadinessBeforeItsCallerCanClose() {
        var scheduled = new ConcurrentLinkedDeque<Runnable>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(
                        new ZLinkStateLane(Runnable::run), scheduled::add);
        registry.register("room", (id, generation) -> backendSpot(generation));
        var first = registry.activate("spot", "room", route()).toCompletableFuture();
        Runnable next;
        while ((next = scheduled.poll()) != null) next.run();
        assertTrue(first.isDone());

        var closed =
                registry.activate("spot", "room", route())
                        .thenApply(activation -> registry.close("spot", 1))
                        .toCompletableFuture();
        while ((next = scheduled.poll()) != null) next.run();
        assertTrue(closed.join(), "successful Ready join left the registry pending");
        registry.closeAll();
    }

    private static ZLinkServiceM6BWireCodec.InstanceRouteFence route() {
        return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                RoutingId.from("target"), 1, "spot", 1, "owner", 1, 1, "version");
    }

    private static ZLinkBackendSpot backendSpot(long generation) {
        return (ZLinkBackendSpot)
                Proxy.newProxyInstance(
                        ZLinkBackendSpot.class.getClassLoader(),
                        new Class<?>[] {ZLinkBackendSpot.class},
                        (proxy, method, arguments) ->
                                switch (method.getName()) {
                                    case "lifecycleGeneration" -> generation;
                                    case "close" -> null;
                                    default -> throw new AssertionError(method.getName());
                                });
    }
}
