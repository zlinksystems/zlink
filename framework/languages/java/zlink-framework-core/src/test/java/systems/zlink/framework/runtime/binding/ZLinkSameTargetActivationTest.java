package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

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
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentLinkedDeque;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Supplier;
import java.util.stream.IntStream;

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
                () -> CompletableFuture.completedFuture(null),
                authority -> CompletableFuture.completedFuture(route()),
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
                            return CompletableFuture.completedFuture(targetRoute(targetRid));
                        }

                        @Override
                        public CompletionStage<Void> activate(
                                String type,
                                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                ZLinkBackendSpot spot) {
                            recordRoutes(spot, admitted, receivedAll::countDown);
                            return ready;
                        }
                    });
            for (long operation = 1; operation <= 3; operation++) {
                assertTrue(
                        target.enqueueRemoteInstanceSpot(
                                targetRid,
                                coldMessage(targetRid, "fifo", operation),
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

    /** 06-spot-address-messaging §4.2: the Store answers neither move nor repeat the arrival. */
    @Test
    void storeReadsThatEndOutOfOrderKeepTheTargetArrivalOrder() throws Exception {
        var ready = new CompletableFuture<Void>();
        var reads = new CopyOnWriteArrayList<CompletableFuture<ZLinkAuthorityReadResult>>();
        var firstRead = new CompletableFuture<Void>();
        var admitted = new CopyOnWriteArrayList<Long>();
        var failures = new CopyOnWriteArrayList<Throwable>();
        var receivedAll = new CountDownLatch(3);
        var targetRid = RoutingId.from("store-order-target");
        try (var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "store-order")) {
            owner.setRoutingId(targetRid);
            var target = (ZLinkJavaRawSpotNode) owner.spotNode();
            target.setInstanceSpotActivationValidator(
                    envelope -> {
                        var read = new CompletableFuture<ZLinkAuthorityReadResult>();
                        reads.add(read);
                        firstRead.complete(null);
                        return read;
                    });
            target.registerInstanceSpotType(
                    "room",
                    new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                        @Override
                        public CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
                                ZLinkInstanceActivationRequest envelope,
                                ZLinkAuthorityReadResult authority) {
                            return CompletableFuture.completedFuture(targetRoute(targetRid));
                        }

                        @Override
                        public CompletionStage<Void> activate(
                                String type,
                                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                ZLinkBackendSpot spot) {
                            recordRoutes(spot, admitted, receivedAll::countDown);
                            return ready;
                        }
                    });
            for (long operation = 1; operation <= 3; operation++) {
                assertTrue(
                        target.enqueueRemoteInstanceSpot(
                                targetRid,
                                coldMessage(targetRid, "store-order", operation),
                                MetadataFrame.getDefaultInstance(),
                                List.of(Message.from(new byte[] {1})),
                                null,
                                reply -> reply.forEach(Message::close),
                                failures::add));
            }
            firstRead.get(2, TimeUnit.SECONDS);
            var missing =
                    new systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing(
                            java.time.Instant.now());
            reads.getFirst().complete(missing);
            for (int next = reads.size() - 1; next > 0; next--) reads.get(next).complete(missing);
            ready.complete(null);
            assertTrue(receivedAll.await(2, TimeUnit.SECONDS));
            assertEquals(List.of(), failures);
            assertEquals(List.of(1L, 2L, 3L), admitted);
            assertEquals(1, reads.size(), "a joined operation read the Store again");
        }
    }

    /** A type stays with a Spot ID only once an authority confirmed it. */
    @ParameterizedTest
    @ValueSource(strings = {"read", "reserve", "admission"})
    void typeOfAFailedFirstActivationDoesNotStay(String failedStep) throws Exception {
        var targetRid = RoutingId.from("failed-type-target");
        var failure = new IllegalStateException(failedStep + " failed");
        var admitted = new CopyOnWriteArrayList<Long>();
        var received = new CompletableFuture<Void>();
        try (var context = Zlink.createContext();
                var owner = new ZLinkJavaRawMeshNode(context, "failed-type")) {
            owner.setRoutingId(targetRid);
            var target = (ZLinkJavaRawSpotNode) owner.spotNode();
            target.setInstanceSpotActivationValidator(
                    envelope ->
                            fails(envelope.stableType(), "read")
                                    ? CompletableFuture.failedFuture(failure)
                                    : CompletableFuture.completedFuture(null));
            for (String type : List.of("room-" + failedStep, "hall"))
                target.registerInstanceSpotType(
                        type,
                        new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                            @Override
                            public <T> CompletionStage<T> admit(Supplier<CompletionStage<T>> work) {
                                return fails(type, "admission")
                                        ? CompletableFuture.failedFuture(failure)
                                        : work.get();
                            }

                            @Override
                            public CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence>
                                    reserve(
                                            ZLinkInstanceActivationRequest envelope,
                                            ZLinkAuthorityReadResult authority) {
                                return fails(type, "reserve")
                                        ? CompletableFuture.failedFuture(failure)
                                        : CompletableFuture.completedFuture(targetRoute(targetRid));
                            }

                            @Override
                            public CompletionStage<Void> activate(
                                    String stableType,
                                    ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                                    ZLinkBackendSpot spot) {
                                recordRoutes(spot, admitted, () -> received.complete(null));
                                return CompletableFuture.completedFuture(null);
                            }
                        });
            var failed = new CompletableFuture<Throwable>();
            enqueueCold(target, targetRid, "room-" + failedStep, 1, failed::complete);
            assertSame(failure, rootCause(failed.get(3, TimeUnit.SECONDS)));

            var refused = new CompletableFuture<Throwable>();
            enqueueCold(target, targetRid, "hall", 2, refused::complete);
            CompletableFuture.anyOf(refused, received).get(3, TimeUnit.SECONDS);
            assertFalse(refused.isDone(), () -> "the failed type stayed: " + refused.join());
            assertEquals(List.of(2L), admitted);
        }
    }

    private static boolean fails(String type, String step) {
        return type.equals("room-" + step);
    }

    private static Throwable rootCause(Throwable failure) {
        while (failure.getCause() != null) failure = failure.getCause();
        return failure;
    }

    private static void enqueueCold(
            ZLinkJavaRawSpotNode target,
            RoutingId targetRid,
            String type,
            long operation,
            java.util.function.Consumer<Throwable> failure) {
        assertTrue(
                target.enqueueRemoteInstanceSpot(
                        targetRid,
                        coldMessage(targetRid, "failed-type", type, operation),
                        MetadataFrame.getDefaultInstance(),
                        List.of(Message.from(new byte[] {1})),
                        null,
                        reply -> reply.forEach(Message::close),
                        failure));
    }

    @Test
    void aNewActivationKeepsItsTypeWhileTheFailedOneSettles() throws Exception {
        var application = new HoldableExecutor();
        var registry = twoTypeRegistry(new ZLinkStateLane(Runnable::run), application);
        try {
            var roomRoute = new CompletableFuture<ZLinkServiceM6BWireCodec.InstanceRouteFence>();
            var room =
                    registry.activate(
                                    "spot",
                                    "room",
                                    Long.MAX_VALUE,
                                    () -> roomRoute,
                                    (spot, admission) -> CompletableFuture.completedFuture(null),
                                    0L)
                            .toCompletableFuture();
            assertTypeRefused(registry, "hall");

            application.hold();
            roomRoute.completeExceptionally(new IllegalStateException("reserve failed"));
            var failedCallers = application.takeHeld();
            assertFalse(failedCallers.isEmpty());
            assertFalse(room.isDone(), "the failed caller must not be told yet");

            var hallRead = new CompletableFuture<ZLinkAuthorityReadResult>();
            var hall = activateType(registry, "hall", hallRead);
            var terminals = registry.terminals().toCompletableFuture();
            assertFalse(terminals.isDone(), "host stop must wait for the failed callers");
            failedCallers.forEach(Runnable::run);
            terminals.get(3, TimeUnit.SECONDS);
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> room.get(3, TimeUnit.SECONDS));
            assertTypeRefused(registry, "room");
            hallRead.complete(null);
            assertEquals("hall", hall.get(3, TimeUnit.SECONDS).stableType());
            assertTypeRefused(registry, "room");
        } finally {
            application.release();
            registry.closeAll();
        }
    }

    @Test
    void confirmedTypeOutlivesALaterFailedActivation() throws Exception {
        var registry = twoTypeRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        try {
            activateType(registry, "room", CompletableFuture.completedFuture(null))
                    .get(3, TimeUnit.SECONDS);
            assertTrue(registry.close("spot", 1));
            var failed =
                    activateType(
                            registry,
                            "room",
                            CompletableFuture.failedFuture(
                                    new IllegalStateException("read failed")));
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> failed.get(3, TimeUnit.SECONDS));
            assertTypeRefused(registry, "hall");
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void confirmedTypeStaysWhenItsOwnActivationFails() throws Exception {
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                (type, route, spot) ->
                        CompletableFuture.failedFuture(
                                new IllegalStateException("initialization failed")));
        registry.register("hall", (id, generation) -> backendSpot(generation));
        try {
            var failed = activateType(registry, "room", CompletableFuture.completedFuture(null));
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> failed.get(3, TimeUnit.SECONDS));
            assertTypeRefused(registry, "hall");
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void firstOfTwoSimultaneousTypesWins() throws Exception {
        var turns = new HoldableExecutor();
        var lane = new ZLinkStateLane(turns);
        var registry = twoTypeRegistry(lane, Runnable::run);
        try {
            turns.hold();
            lane.runAsync(() -> {});
            // Both have chosen their type before either has claimed the Spot ID.
            var room = claimOnBusyLane(registry, "room");
            var hall = claimOnBusyLane(registry, "hall");
            turns.release();
            assertTypeRefused(hall);
            assertEquals("room", room.get(3, TimeUnit.SECONDS).stableType());
        } finally {
            turns.release();
            registry.closeAll();
        }
    }

    /** Returns once the caller waits for the lane, which its own thread does. */
    private static CompletableFuture<ZLinkJavaInstanceSpotRegistry.Activation> claimOnBusyLane(
            ZLinkJavaInstanceSpotRegistry registry, String type) {
        var result = new CompletableFuture<ZLinkJavaInstanceSpotRegistry.Activation>();
        var caller =
                Thread.ofPlatform()
                        .daemon()
                        .start(
                                () ->
                                        activateType(
                                                        registry,
                                                        type,
                                                        CompletableFuture.completedFuture(null))
                                                .whenComplete(
                                                        (value, failure) -> {
                                                            if (failure == null)
                                                                result.complete(value);
                                                            else
                                                                result.completeExceptionally(
                                                                        failure);
                                                        }));
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (caller.getState() != Thread.State.WAITING) {
            assertTrue(System.nanoTime() < until, "the caller must wait for the lane");
            Thread.onSpinWait();
        }
        return result;
    }

    @Test
    void unansweredFirstReadHoldsNeitherAnAdmissionNorHostStop() throws Exception {
        var ready = new CompletableFuture<Void>();
        var admissions = new AtomicInteger();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ReadPhaseHandler(ready) {
                    @Override
                    public <T> CompletionStage<T> admit(Supplier<CompletionStage<T>> work) {
                        admissions.incrementAndGet();
                        return work.get();
                    }
                });
        try {
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var entered = new ArrayList<Integer>();
            var first = activate(registry, "room", read, false, entered, 1);
            var joined = activate(registry, "room", read, true, entered, 2);
            assertEquals(0, admissions.get(), "an unanswered Store read held an admission");
            assertTrue(
                    registry.terminals().toCompletableFuture().isDone(),
                    "host stop waited for an unanswered Store read");

            read.complete(null);
            assertEquals(1, admissions.get());
            var terminals = registry.terminals().toCompletableFuture();
            assertFalse(terminals.isDone(), "host stop must wait for a started activation");
            ready.complete(null);
            first.get(3, TimeUnit.SECONDS);
            joined.get(3, TimeUnit.SECONDS);
            terminals.get(3, TimeUnit.SECONDS);
            assertEquals(List.of(1, 2), entered);
        } finally {
            registry.closeAll();
        }
    }

    /** Host stop ends the read, while the application can still be busy. */
    @Test
    void failedReadEndsItsMessagesWithoutTheApplication() throws Exception {
        var application = new HoldableExecutor();
        var registry = twoTypeRegistry(new ZLinkStateLane(Runnable::run), application);
        try {
            var failure = new IllegalStateException("Store closed");
            var ended = new ArrayList<Integer>();
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var messages = IntStream.range(0, 10_000).boxed().toList();
            for (int message : messages)
                activateType(registry, "room", read)
                        .whenComplete(
                                (value, refusal) -> {
                                    if (rootCause(refusal) == failure) ended.add(message);
                                });
            application.hold();
            read.completeExceptionally(failure);
            assertEquals(messages, ended.stream().sorted().toList());
            assertTrue(registry.terminals().toCompletableFuture().isDone());
            assertTrue(application.takeHeld().isEmpty());
            assertEquals(Set.of(), registry.activations.keySet());
        } finally {
            application.release();
            registry.closeAll();
        }
    }

    @Test
    void requestThatExpiredBehindTheFirstReadDoesNotEnterTheQueue() throws Exception {
        var ready = new CompletableFuture<Void>();
        var expired = new java.util.concurrent.atomic.AtomicBoolean();
        var refusal = new IllegalStateException("deadline");
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ReadPhaseHandler(ready) {
                    @Override
                    public RuntimeException expiryRefusal(boolean request, long deadlineUnixMs) {
                        return request && expired.get() ? refusal : null;
                    }
                });
        try {
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var entered = new ArrayList<Integer>();
            var first = activate(registry, "room", read, false, entered, 1);
            var duringRead = activate(registry, "room", read, true, entered, 2);
            read.complete(null);
            var duringInitialization = activate(registry, "room", read, true, entered, 3);
            expired.set(true);
            ready.complete(null);

            first.get(3, TimeUnit.SECONDS);
            var failure =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> duringRead.get(3, TimeUnit.SECONDS));
            assertSame(refusal, rootCause(failure));
            duringInitialization.get(3, TimeUnit.SECONDS);
            assertEquals(List.of(1, 3), entered);
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void terminalsWaitForFailureDeliveryAndCompleteEvenWhenDeliveryThrows() throws Exception {
        var ready = new CompletableFuture<Void>();
        var application = new HoldableExecutor();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), application);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ReadPhaseHandler(ready) {});
        try {
            var read = CompletableFuture.<ZLinkAuthorityReadResult>completedFuture(null);
            var delivered = new java.util.concurrent.atomic.AtomicInteger();
            var first =
                    registry.activate(
                                    "spot",
                                    "room",
                                    Long.MAX_VALUE,
                                    () -> read,
                                    ignored -> CompletableFuture.completedFuture(route()),
                                    (spot, admission) -> {
                                        admission.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    0L,
                                    true,
                                    null,
                                    null,
                                    failure -> {
                                        delivered.incrementAndGet();
                                        throw new IllegalStateException("delivery failed");
                                    })
                            .toCompletableFuture();
            application.hold();
            ready.completeExceptionally(new IllegalStateException("init failed"));
            var terminals = registry.terminals().toCompletableFuture();
            assertFalse(
                    terminals.isDone(),
                    "terminals must wait until failure delivery finishes on application executor");
            assertEquals(0, delivered.get());

            application.release();
            assertThrows(
                    java.util.concurrent.ExecutionException.class,
                    () -> first.get(3, TimeUnit.SECONDS));
            terminals.get(3, TimeUnit.SECONDS);
            assertEquals(1, delivered.get());
            assertEquals(Set.of(), registry.activations.keySet());
        } finally {
            application.release();
            registry.closeAll();
        }
    }

    @Test
    void onAdmittedRunsAfterFirstReadForLeaderAndJoinedWaiters() throws Exception {
        var ready = new CompletableFuture<Void>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ReadPhaseHandler(ready) {});
        try {
            var read = new CompletableFuture<ZLinkAuthorityReadResult>();
            var admitted = new ArrayList<Integer>();
            var first =
                    registry.activate(
                                    "spot",
                                    "room",
                                    Long.MAX_VALUE,
                                    () -> read,
                                    ignored -> CompletableFuture.completedFuture(route()),
                                    (spot, admission) -> {
                                        admission.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    0L,
                                    true,
                                    null,
                                    () -> admitted.add(1),
                                    null)
                            .toCompletableFuture();
            var duringRead =
                    registry.activate(
                                    "spot",
                                    "room",
                                    Long.MAX_VALUE,
                                    () -> read,
                                    ignored -> CompletableFuture.completedFuture(route()),
                                    (spot, admission) -> {
                                        admission.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    0L,
                                    true,
                                    null,
                                    () -> admitted.add(2),
                                    null)
                            .toCompletableFuture();
            assertEquals(List.of(), admitted, "unanswered read must not admit waiters");

            read.complete(null);
            assertEquals(List.of(1, 2), admitted);

            var afterRead =
                    registry.activate(
                                    "spot",
                                    "room",
                                    Long.MAX_VALUE,
                                    () -> read,
                                    ignored -> CompletableFuture.completedFuture(route()),
                                    (spot, admission) -> {
                                        admission.complete(null);
                                        return CompletableFuture.completedFuture(null);
                                    },
                                    0L,
                                    true,
                                    null,
                                    () -> admitted.add(3),
                                    null)
                            .toCompletableFuture();
            assertEquals(List.of(1, 2, 3), admitted);

            ready.complete(null);
            first.get(3, TimeUnit.SECONDS);
            duringRead.get(3, TimeUnit.SECONDS);
            afterRead.get(3, TimeUnit.SECONDS);
        } finally {
            registry.closeAll();
        }
    }

    private abstract static class ReadPhaseHandler
            implements ZLinkInternalMeshNode.InstanceSpotActivationHandler {
        private final CompletionStage<Void> ready;

        ReadPhaseHandler(CompletionStage<Void> ready) {
            this.ready = ready;
        }

        @Override
        public CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot) {
            return ready;
        }
    }

    private static ZLinkJavaInstanceSpotRegistry twoTypeRegistry(
            ZLinkStateLane lane, java.util.concurrent.Executor application) {
        var registry = new ZLinkJavaInstanceSpotRegistry(lane, application);
        for (String type : List.of("room", "hall"))
            registry.register(type, (id, generation) -> backendSpot(generation));
        return registry;
    }

    private static CompletableFuture<ZLinkJavaInstanceSpotRegistry.Activation> activateType(
            ZLinkJavaInstanceSpotRegistry registry,
            String type,
            CompletableFuture<ZLinkAuthorityReadResult> read) {
        // A type that is already known is refused before a stage exists.
        return CompletableFuture.completedFuture(null)
                .thenCompose(ignored -> activate(registry, type, read, true, new ArrayList<>(), 0));
    }

    private static CompletableFuture<ZLinkJavaInstanceSpotRegistry.Activation> activate(
            ZLinkJavaInstanceSpotRegistry registry,
            String type,
            CompletableFuture<ZLinkAuthorityReadResult> read,
            boolean request,
            List<Integer> entered,
            int message) {
        return registry.activate(
                        "spot",
                        type,
                        Long.MAX_VALUE,
                        () -> read,
                        authority -> CompletableFuture.completedFuture(route()),
                        (spot, admission) -> {
                            entered.add(message);
                            return CompletableFuture.completedFuture(null);
                        },
                        0L,
                        request,
                        null)
                .toCompletableFuture();
    }

    private static void assertTypeRefused(ZLinkJavaInstanceSpotRegistry registry, String type) {
        var refused = activateType(registry, type, CompletableFuture.completedFuture(null));
        assertTypeRefused(refused);
    }

    private static void assertTypeRefused(CompletableFuture<?> refused) {
        var failure =
                assertThrows(
                        java.util.concurrent.ExecutionException.class,
                        () -> refused.get(3, TimeUnit.SECONDS));
        assertEquals(
                "Instance Spot stable type does not match authority",
                rootCause(failure).getMessage());
    }

    private static ZLinkServiceM6BWireCodec.InstanceSpotMessage coldMessage(
            RoutingId targetRid, String meshName, long operation) {
        return coldMessage(targetRid, meshName, "room", operation);
    }

    private static ZLinkServiceM6BWireCodec.InstanceSpotMessage coldMessage(
            RoutingId targetRid, String meshName, String type, long operation) {
        return new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                        targetRid, 1, "spot", meshName, type, "1", Long.MAX_VALUE),
                true,
                1,
                targetRid,
                null,
                false,
                1571,
                operation,
                null);
    }

    private static void recordRoutes(
            ZLinkBackendSpot spot, List<Long> admitted, Runnable received) {
        spot.onDispatchEvent(
                new ZLinkInternalAsyncSpotDispatchHandler() {
                    @Override
                    public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
                        return CompletableFuture.completedFuture(null);
                    }

                    @Override
                    public CompletionStage<Void> handleRoute(
                            ZLinkBackendReceived message, CompletableFuture<Void> admission) {
                        admitted.add(message.activationMessage().orElseThrow().operationLow());
                        admission.complete(null);
                        message.close();
                        received.run();
                        return CompletableFuture.completedFuture(null);
                    }
                });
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

    /** A host can lose the Spot between its registration and the end of its activation. */
    @Test
    void operationAfterASpotClosedDuringItsActivationStartsItsOwn() throws Exception {
        var ready = new CompletableFuture<Void>();
        var created = new CopyOnWriteArrayList<Long>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> {
                    created.add(generation);
                    return backendSpot(generation);
                },
                (type, route, spot) -> ready);
        try {
            var lost = registry.activate("spot", "room", route()).toCompletableFuture();
            assertFalse(registry.close("spot", created.getFirst()));
            ready.complete(null);
            lost.get(3, TimeUnit.SECONDS);
            registry.activate("spot", "room", route())
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals(2, created.size());
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void operationClaimedAfterTheTailWasReadStillEntersBeforeTheQueueOpens() throws Exception {
        var ready = new CompletableFuture<Void>();
        var opened = new CompletableFuture<Void>();
        var application = new HoldableExecutor();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), application);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new ZLinkInternalMeshNode.InstanceSpotActivationHandler() {
                    @Override
                    public <T> CompletionStage<T> admit(Supplier<CompletionStage<T>> work) {
                        return work.get().whenComplete((ignored, failure) -> opened.complete(null));
                    }

                    @Override
                    public CompletionStage<Void> activate(
                            String stableType,
                            ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                            ZLinkBackendSpot backendSpot) {
                        return ready;
                    }
                });
        var scheduled = new ArrayList<Integer>();
        var released = new AtomicInteger();
        var arrivedWhileJoining = new ArrayList<CompletionStage<?>>();
        try {
            var first = submitDuringActivation(registry, "a", 1, 10, 1, scheduled, released);
            var joined =
                    registry.activate(
                            "spot",
                            "room",
                            route(),
                            Long.MAX_VALUE,
                            (spot, admission) -> {
                                scheduled.add(2);
                                // The registry already read this operation as the tail. Another
                                // source claims the next place, and its submission is held.
                                application.hold();
                                arrivedWhileJoining.add(
                                        submitDuringActivation(
                                                registry, "b", 1, 11, 3, scheduled, released));
                                return CompletableFuture.completedFuture(null);
                            });
            ready.complete(null);
            assertEquals(List.of(1, 2), scheduled);
            assertFalse(opened.isDone(), "the queue must stay closed for the claimed operation");

            // The first operation is still activating, so its duplicate is dropped.
            var duplicate = submitDuringActivation(registry, "a", 1, 10, 4, scheduled, released);
            // Once the queue opens, the same operation is a message for the existing Spot.
            var afterOpen =
                    opened.thenCompose(
                            ignored ->
                                    submitDuringActivation(
                                            registry, "a", 1, 10, 5, scheduled, released));
            application.release();

            opened.get(3, TimeUnit.SECONDS);
            assertNull(duplicate.toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertNotNull(afterOpen.toCompletableFuture().get(3, TimeUnit.SECONDS));
            first.toCompletableFuture().get(3, TimeUnit.SECONDS);
            joined.toCompletableFuture().get(3, TimeUnit.SECONDS);
            arrivedWhileJoining.getFirst().toCompletableFuture().get(3, TimeUnit.SECONDS);
            assertEquals(List.of(1, 2, 3, 5), scheduled);
            assertEquals(4, released.get());
        } finally {
            application.release();
            registry.closeAll();
        }
    }

    /** The turn that registers the Spot also completes its activation. */
    @Test
    void operationClaimedRightAfterRegistrationSubmitsBeforeItReturns() {
        var laneTasks = new ConcurrentLinkedDeque<Runnable>();
        var registered = new AtomicInteger();
        var scheduled = new ArrayList<Integer>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(
                        new ZLinkStateLane(laneTasks::add), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new SubmittingHandler() {
                    @Override
                    CompletionStage<Void> activate(Supplier<CompletionStage<Void>> submitFirst) {
                        submitFirst.get();
                        return CompletableFuture.completedFuture(null);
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
                                    enqueueFirst,
                            boolean request,
                            JoinAdmission admitJoined) {
                        enqueueFirst.apply(backendSpot, new CompletableFuture<>());
                        return admitJoined.admit(
                                registered::incrementAndGet,
                                () -> CompletableFuture.completedFuture(null));
                    }
                });
        try {
            for (int operation = 1; operation <= 2; operation++) {
                int submitted = operation;
                registry.activate(
                        "spot",
                        "room",
                        route(),
                        Long.MAX_VALUE,
                        (spot, admission) -> {
                            scheduled.add(submitted);
                            return CompletableFuture.completedFuture(null);
                        });
                if (operation == 1) {
                    assertEquals(0, registered.get());
                    laneTasks.remove().run();
                    assertEquals(1, registered.get());
                }
            }
            assertEquals(List.of(1, 2), scheduled);
        } finally {
            registry.closeAll();
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void operationAfterAFailedActivationStartsItsOwn(boolean joins) throws Exception {
        var ready = new CompletableFuture<Void>();
        var created = new AtomicInteger();
        var application = new HoldableExecutor();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), application);
        registry.register(
                "room",
                (id, generation) -> {
                    created.incrementAndGet();
                    return backendSpot(generation);
                },
                (type, route, spot) ->
                        created.get() == 1 ? ready : CompletableFuture.completedFuture(null));
        var scheduled = new ArrayList<Integer>();
        var released = new AtomicInteger();
        try {
            var first = submitDuringActivation(registry, "a", 1, 1, 1, scheduled, released);
            var failing = new ArrayList<CompletionStage<?>>(List.of(first));
            if (joins)
                failing.add(submitDuringActivation(registry, "a", 1, 2, 2, scheduled, released));

            var failure = new IllegalStateException("activation failed");
            application.hold();
            ready.completeExceptionally(failure);
            // The callers of the failed activation have not been told yet.
            var failedCallers = application.takeHeld();
            assertFalse(failedCallers.isEmpty());
            assertFalse(failing.getLast().toCompletableFuture().isDone());
            assertFalse(
                    registry.terminals().toCompletableFuture().isDone(),
                    "host stop must wait for the failed callers");

            var retried = submitDuringActivation(registry, "a", 1, 1, 3, scheduled, released);
            assertNotNull(retried.toCompletableFuture().get(3, TimeUnit.SECONDS));
            assertEquals(2, created.get());
            assertEquals(List.of(3), scheduled);
            var terminals = registry.terminals().toCompletableFuture();
            assertFalse(terminals.isDone(), "host stop must still wait for the failed callers");

            failedCallers.forEach(Runnable::run);
            terminals.get(3, TimeUnit.SECONDS);
            for (var failed : failing) {
                var reported =
                        assertThrows(
                                java.util.concurrent.ExecutionException.class,
                                () -> failed.toCompletableFuture().get(3, TimeUnit.SECONDS));
                assertSame(failure, reported.getCause());
            }
            // The late cleanup of the failed callers leaves the restarted activation in place.
            submitDuringActivation(registry, "a", 1, 4, 4, scheduled, released)
                    .toCompletableFuture()
                    .get(3, TimeUnit.SECONDS);
            assertEquals(2, created.get());
            assertEquals(List.of(3, 4), scheduled);
        } finally {
            application.release();
            registry.closeAll();
        }
    }

    @Test
    void failureAfterTheFirstMessageWasSubmittedIsReportedOnceBehindItsQueueTerminal()
            throws Exception {
        var ready = new CompletableFuture<Void>();
        var firstTerminal = new CompletableFuture<Void>();
        var events = new ArrayList<String>();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new SubmittingHandler() {
                    @Override
                    CompletionStage<Void> activate(Supplier<CompletionStage<Void>> submitFirst) {
                        submitFirst.get();
                        return ready;
                    }
                });
        try {
            var result =
                    registry.activate(
                                    "spot",
                                    "room",
                                    route(),
                                    Long.MAX_VALUE,
                                    (spot, admission) -> firstTerminal)
                            .toCompletableFuture();
            result.whenComplete((ignored, failure) -> events.add("caller"));
            var commitFailure = new IllegalStateException("commit failed");
            ready.completeExceptionally(commitFailure);
            assertFalse(
                    result.isDone(), "the queue still owns the first message and its resources");

            events.add("queue");
            firstTerminal.completeExceptionally(new IllegalStateException("queue discarded"));
            var reported =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> result.get(3, TimeUnit.SECONDS));
            assertSame(commitFailure, reported.getCause());
            assertEquals(List.of("queue", "caller"), events);
        } finally {
            registry.closeAll();
        }
    }

    @Test
    void firstMessageIsNotSubmittedOnceItsActivationHasFailed() throws Exception {
        var ready = new CompletableFuture<Void>();
        var submission = new CompletableFuture<Supplier<CompletionStage<Void>>>();
        var submitted = new AtomicInteger();
        var registry =
                new ZLinkJavaInstanceSpotRegistry(new ZLinkStateLane(Runnable::run), Runnable::run);
        registry.register(
                "room",
                (id, generation) -> backendSpot(generation),
                new SubmittingHandler() {
                    @Override
                    CompletionStage<Void> activate(Supplier<CompletionStage<Void>> submitFirst) {
                        submission.complete(submitFirst);
                        return ready;
                    }
                });
        try {
            var result =
                    registry.activate(
                                    "spot",
                                    "room",
                                    route(),
                                    Long.MAX_VALUE,
                                    (spot, admission) -> {
                                        submitted.incrementAndGet();
                                        return CompletableFuture.completedFuture(null);
                                    })
                            .toCompletableFuture();
            var expired = new IllegalStateException("deadline");
            ready.completeExceptionally(expired);
            var reported =
                    assertThrows(
                            java.util.concurrent.ExecutionException.class,
                            () -> result.get(3, TimeUnit.SECONDS));
            assertSame(expired, reported.getCause());

            var late = submission.get(3, TimeUnit.SECONDS);
            assertThrows(IllegalStateException.class, late::get);
            assertEquals(0, submitted.get(), "the caller has already released this message");
        } finally {
            registry.closeAll();
        }
    }

    /** Submits the first message itself instead of after a finished activation. */
    private abstract static class SubmittingHandler
            implements ZLinkInternalMeshNode.InstanceSpotActivationHandler {
        abstract CompletionStage<Void> activate(Supplier<CompletionStage<Void>> submitFirst);

        @Override
        public CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot) {
            throw new AssertionError("the first message was not offered");
        }

        @Override
        public CompletionStage<Void> activate(
                String stableType,
                ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                ZLinkBackendSpot backendSpot,
                long deadlineUnixMs,
                java.util.function.BiFunction<
                                ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                        enqueueFirst) {
            return activate(() -> enqueueFirst.apply(backendSpot, new CompletableFuture<>()));
        }
    }

    /** Runs work inline, or keeps it while held so a test can place other work before it. */
    private static final class HoldableExecutor implements java.util.concurrent.Executor {
        private final List<Runnable> held = new ArrayList<>();
        private boolean holding;

        @Override
        public void execute(Runnable command) {
            if (holding) held.add(command);
            else command.run();
        }

        void hold() {
            holding = true;
        }

        List<Runnable> takeHeld() {
            holding = false;
            var taken = List.copyOf(held);
            held.clear();
            return taken;
        }

        void release() {
            takeHeld().forEach(Runnable::run);
        }
    }

    private static ZLinkServiceM6BWireCodec.InstanceRouteFence route() {
        return targetRoute(RoutingId.from("target"));
    }

    private static ZLinkServiceM6BWireCodec.InstanceRouteFence targetRoute(RoutingId targetRid) {
        return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                targetRid, 1, "spot", 1, "owner", 1, 1, "version");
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
