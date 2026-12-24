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

    @Test
    void joinArrivingAfterTailReadAndLaterMessagePreserveOrder() throws Exception {
        var ready = new CompletableFuture<Void>();
        var f1Entered = new CompletableFuture<Void>();
        var f1Release = new CompletableFuture<Void>();
        var f2Entered = new CompletableFuture<Void>();
        var f2Release = new CompletableFuture<Void>();
        var laneQueue = new ConcurrentLinkedDeque<Runnable>();
        var ingressLane = new ZLinkStateLane(laneQueue::add);
        var appQueue = new ConcurrentLinkedDeque<Runnable>();
        var scheduled = new CopyOnWriteArrayList<Integer>();
        var released = new AtomicInteger();
        var registry = new ZLinkJavaInstanceSpotRegistry(ingressLane, appQueue::add);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                    @Override
                    public CompletionStage<Void> activate(
                            String stableType,
                            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                            ZLinkBackendSpot backendSpot) {
                        return ready;
                    }
                });
        Runnable drainAll =
                () -> {
                    while (!laneQueue.isEmpty() || !appQueue.isEmpty()) {
                        Runnable task;
                        while ((task = laneQueue.poll()) != null) task.run();
                        while ((task = appQueue.poll()) != null) task.run();
                    }
                };
        try {
            var first =
                    submitWithHook(
                            registry, "a", 1, 10, 1, scheduled, released, null, null);
            drainAll.run();
            var f1 =
                    submitWithHook(
                            registry, "a", 1, 11, 2, scheduled, released, f1Entered, f1Release);
            drainAll.run();

            ready.complete(null);
            // Turn 1 of admitJoined reads tail = f1 and releases f1.
            drainAll.run();
            f1Entered.get(3, TimeUnit.SECONDS);

            // f2 arrives AFTER tail = f1 was already read; duplicate of Op10 arrives before queue opens.
            var f2 =
                    submitWithHook(
                            registry, "a", 1, 12, 3, scheduled, released, f2Entered, f2Release);
            var dupBeforeOpen =
                    submitWithHook(
                            registry, "a", 1, 10, 99, scheduled, released, null, null);
            drainAll.run();
            assertTrue(dupBeforeOpen.toCompletableFuture().isDone(), "duplicate before open must drop");
            assertNull(dupBeforeOpen.toCompletableFuture().join());

            // Release f1; admitJoined MUST re-read tail = f2 and wait for f2 before opening.
            f1Release.complete(null);
            drainAll.run();
            assertFalse(first.toCompletableFuture().isDone(), "must wait for f2 before finishing");
            f2Entered.get(3, TimeUnit.SECONDS);

            // Release f2; now admitJoined closes the join turn and clears first.
            f2Release.complete(null);
            drainAll.run();

            // Same operation ID after queue opened MUST run as a normal message on the Spot.
            var sameAfterOpen =
                    submitWithHook(
                            registry, "a", 1, 10, 4, scheduled, released, null, null);
            drainAll.run();

            CompletableFuture.allOf(
                            first.toCompletableFuture(),
                            f1.toCompletableFuture(),
                            f2.toCompletableFuture(),
                            sameAfterOpen.toCompletableFuture())
                    .get(3, TimeUnit.SECONDS);
            assertEquals(List.of(1, 2, 3, 4), scheduled);
        } finally {
            ready.complete(null);
            f1Release.complete(null);
            f2Release.complete(null);
            drainAll.run();
            registry.closeAll();
        }
    }

    @Test
    void newOperationAfterFailureDoesNotInheritPreviousFailure() throws Exception {
        var ready = new CompletableFuture<Void>();
        var ready2 = new CompletableFuture<Void>();
        var created = new AtomicInteger();
        var laneQueue = new ConcurrentLinkedDeque<Runnable>();
        var appQueue = new ConcurrentLinkedDeque<Runnable>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(laneQueue::add), appQueue::add);
        registry.register(
                "room",
                (id, generation) -> {
                    created.incrementAndGet();
                    return backendSpot(generation);
                },
                (type, route, spot) -> created.get() == 1 ? ready : ready2);
        Runnable drainLane =
                () -> {
                    Runnable task;
                    while ((task = laneQueue.poll()) != null) task.run();
                };
        Runnable drainApp =
                () -> {
                    Runnable task;
                    while ((task = appQueue.poll()) != null) task.run();
                };
        var scheduled = new CopyOnWriteArrayList<Integer>();
        var released = new AtomicInteger();
        try {
            var op1 = submitDuringActivation(registry, "a", 1, 1, 1, scheduled, released);
            drainLane.run();
            drainApp.run();
            var op2 = submitDuringActivation(registry, "a", 1, 2, 2, scheduled, released);
            drainLane.run();
            drainApp.run();

            // Fail op1 and process ONLY ingressLane, leaving op2's appQueue tasks unrun.
            var failure = new IllegalStateException("activation failed");
            ready.completeExceptionally(failure);
            drainLane.run();

            // Submit fresh op3 (and retry of op1's ID) before op2's terminal/removal runs.
            var op3 =
                    registry.activate(
                            "spot",
                            "room",
                            Long.MAX_VALUE,
                            () -> CompletableFuture.completedFuture(route()),
                            (spot, admission) -> {
                                scheduled.add(3);
                                admission.complete(null);
                                return CompletableFuture.completedFuture(null);
                            });
            drainLane.run();
            ready2.complete(null);
            // Do NOT drain appQueue for op2 yet; check op3 gets a fresh activation once app runs.
            drainApp.run();
            drainLane.run();
            drainApp.run();
            drainLane.run();
            drainApp.run();

            assertTrue(op1.toCompletableFuture().isCompletedExceptionally());
            assertTrue(op2.toCompletableFuture().isCompletedExceptionally());
            assertEquals(2, created.get(), "new operation after failure must start a fresh activation");
            op3.toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(List.of(3), scheduled);
        } finally {
            ready.complete(null);
            ready2.complete(null);
            drainLane.run();
            drainApp.run();
            registry.closeAll();
        }
    }

    @Test
    void failureAfterEnqueueWaitsForFirstTerminalBeforeNotifyingCaller() throws Exception {
        var ready = new CompletableFuture<Void>();
        var firstTerminal = new CompletableFuture<Void>();
        var enqueued = new CompletableFuture<Void>();
        var cleanupDone = new java.util.concurrent.atomic.AtomicBoolean();
        var laneQueue = new ConcurrentLinkedDeque<Runnable>();
        var appQueue = new ConcurrentLinkedDeque<Runnable>();
        var targetRid = RoutingId.from("target");
        try (var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "first-terminal")) {
            owner.setRoutingId(targetRid);
            var target = (ZLinkJavaRawSpotNode) owner.spotNode();
            target.setInstanceSpotActivationValidator(
                    envelope ->
                            CompletableFuture.completedFuture(
                                    new systems.zlink.framework.runtime.internal.locations
                                            .ZLinkAuthorityMissing(java.time.Instant.now())));
            target.registerInstanceSpotType(
                    "room",
                    new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                        @Override
                        public CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
                                ZLinkInstanceActivationRequest envelope,
                                ZLinkAuthorityReadResult authority) {
                            return CompletableFuture.completedFuture(
                                    new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                                            targetRid, 1, "spot", 1, "owner", 1, 1, "version"));
                        }

                        @Override
                        public CompletionStage<Void> activate(
                                String stableType,
                                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                ZLinkBackendSpot backendSpot) {
                            return ready;
                        }

                        @Override
                        public CompletionStage<Void> activate(
                                String stableType,
                                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                ZLinkBackendSpot backendSpot,
                                long deadlineUnixMs,
                                java.util.function.BiFunction<
                                                ZLinkBackendSpot,
                                                CompletableFuture<Void>,
                                                CompletionStage<Void>>
                                        enqueueFirst) {
                            backendSpot.onDispatchEvent(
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
                                            admission.complete(null);
                                            enqueued.complete(null);
                                            return firstTerminal;
                                        }
                                    });
                            enqueueFirst.apply(backendSpot, new CompletableFuture<>());
                            return ready;
                        }
                    });
            var failureReported = new CompletableFuture<Throwable>();
            var failuresCount = new AtomicInteger();
            var header =
                    new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                            new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                                    targetRid, 1, "spot", "first-terminal", "room", "1", Long.MAX_VALUE),
                            true,
                            1,
                            targetRid,
                            null,
                            false,
                            1571,
                            77L,
                            null);
            assertTrue(
                    target.enqueueRemoteInstanceSpot(
                            targetRid,
                            header,
                            MetadataFrame.getDefaultInstance(),
                            List.of(Message.from(new byte[] {1})),
                            null,
                            reply -> reply.forEach(Message::close),
                            err -> {
                                failuresCount.incrementAndGet();
                                failureReported.complete(err);
                            }));
            enqueued.get(3, TimeUnit.SECONDS);
            var commitFailure = new IllegalStateException("commit failed");
            ready.completeExceptionally(commitFailure);
            assertThrows(
                    java.util.concurrent.TimeoutException.class,
                    () -> failureReported.get(150, TimeUnit.MILLISECONDS),
                    "registry must wait for firstTerminal after enqueueFirst before reporting failure");
            cleanupDone.set(true);
            firstTerminal.completeExceptionally(commitFailure);
            assertSame(commitFailure, failureReported.get(3, TimeUnit.SECONDS));
            assertEquals(1, failuresCount.get());
            assertTrue(cleanupDone.get());
        } finally {
            firstTerminal.complete(null);
            ready.complete(null);
        }
    }

    private static CompletionStage<ZLinkJavaInstanceSpotRegistry.Activation> submitWithHook(
            ZLinkJavaInstanceSpotRegistry registry,
            String source,
            long generation,
            long operation,
            int payload,
            List<Integer> scheduled,
            AtomicInteger released,
            CompletableFuture<Void> entered,
            CompletableFuture<Void> release) {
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
                    if (entered != null) entered.complete(null);
                    CompletionStage<Void> wait =
                            release == null ? CompletableFuture.completedFuture(null) : release;
                    return wait.thenRun(
                            () -> {
                                scheduled.add(payload);
                                admission.complete(null);
                                received.close();
                            });
                },
                1L,
                false,
                received);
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
