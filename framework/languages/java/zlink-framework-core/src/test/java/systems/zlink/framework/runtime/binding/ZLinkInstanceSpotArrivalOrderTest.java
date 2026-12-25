package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityMissing;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityReadResult;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.Executor;
import java.util.concurrent.LinkedBlockingQueue;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.BiFunction;
import java.util.function.Predicate;
import java.util.function.Supplier;

/**
 * The messages one origin sends to one Instance Spot enter its queue in arrival order, whichever
 * route they carry and in whatever order their Store reads end (00-foundation/04-interaction-model
 * §4, 05-location-relocation/01-location-runtime §6).
 */
final class ZLinkInstanceSpotArrivalOrderTest {
    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void readyMessagesKeepArrivalOrderWhenTheirReadsEndOutOfOrder(boolean sourceRead)
            throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            fixture.holdAuthority = !sourceRead;
            fixture.holdSource = sourceRead;
            fixture.sendReady("spot", 1);
            fixture.sendReady("spot", 2);
            fixture.endRead(1, sourceRead);
            fixture.drain();
            assertEquals(List.of(), fixture.entered, "the later message must wait");
            fixture.endRead(0, sourceRead);
            fixture.drain();
            assertEquals(List.of(1L, 2L), fixture.entered);
            assertEquals(List.of(), fixture.failures);
            assertTrue(fixture.order().isEmpty());
        }
    }

    @Test
    void messageWhoseReadsHaveEndedTakesNoPlaceUnlessOneWaitsAhead() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            fixture.sendReady("spot", 1);
            assertTrue(fixture.order().isEmpty(), "nothing to wait for");
            assertEquals(1, fixture.tasks.size(), "the message must leave at once");
            fixture.drain();

            fixture.holdAuthority = true;
            fixture.sendReady("spot", 2);
            fixture.holdAuthority = false;
            fixture.sendReady("spot", 3);
            fixture.drain();
            assertEquals(List.of(1L), fixture.entered);
            fixture.endRead(0, false);
            fixture.drain();
            assertEquals(List.of(1L, 2L, 3L), fixture.entered);
            assertTrue(fixture.order().isEmpty());
        }
    }

    @Test
    void waitingMessageDoesNotHoldAnotherSpot() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            fixture.register("other");
            fixture.holdAuthority = true;
            fixture.sendReady("spot", 1);
            fixture.holdAuthority = false;
            fixture.sendReady("other", 2);
            fixture.drain();
            assertEquals(List.of(2L), fixture.entered);
            fixture.endRead(0, false);
            fixture.drain();
            assertEquals(List.of(2L, 1L), fixture.entered);
        }
    }

    /** Whatever ends the reads of the first message, it fails once and the next one runs. */
    @ParameterizedTest
    @ValueSource(
            strings = {"refused", "failed", "cancelled", "source failed", "source unknown", "lost"})
    void messageThatEndsInItsReadsReleasesTheNextMessage(String end) throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            boolean sourceRead = end.startsWith("source");
            fixture.holdAuthority = !sourceRead;
            fixture.holdSource = sourceRead;
            fixture.sendReady("spot", 1);
            fixture.sendReady("spot", 2);
            fixture.endRead(1, sourceRead);
            var refusal = new IllegalStateException(end);
            switch (end) {
                case "refused" -> fixture.authorityReads.get(0).complete(refusal);
                case "failed" -> fixture.authorityReads.get(0).completeExceptionally(refusal);
                case "cancelled" -> fixture.authorityReads.get(0).cancel(false);
                case "source failed" -> fixture.sourceReads.get(0).completeExceptionally(refusal);
                case "source unknown" -> fixture.sourceReads.get(0).complete(Optional.empty());
                default -> {
                    fixture.target.instanceAuthorities.clear();
                    fixture.endRead(0, false);
                    fixture.runNext();
                    fixture.register("spot");
                }
            }
            fixture.drain();
            assertEquals(List.of(2L), fixture.entered);
            assertEquals(1, fixture.failures.size());
            if (end.equals("refused") || end.endsWith("failed"))
                assertSame(refusal, fixture.failures.getFirst());
            assertTrue(fixture.order().isEmpty());
        }
    }

    @Test
    void executorRefusalReleasesTheNextMessage() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            fixture.holdAuthority = true;
            fixture.sendReady("spot", 1);
            fixture.sendReady("spot", 2);
            fixture.refuseDispatch = true;
            fixture.endRead(0, false);
            fixture.refuseDispatch = false;
            assertEquals(1, fixture.failures.size());
            fixture.endRead(1, false);
            fixture.drain();
            assertEquals(List.of(2L), fixture.entered);
            assertEquals(1, fixture.failures.size());
            assertTrue(fixture.order().isEmpty());
        }
    }

    @Test
    void nodeCloseFailsEveryWaitingMessageOnce() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.register("spot");
            fixture.holdAuthority = true;
            fixture.sendReady("spot", 1);
            fixture.sendReady("spot", 2);
            fixture.sendCold("spot", 3);
            assertTrue(
                    fixture.target.instanceActivationTerminals().toCompletableFuture().isDone(),
                    "host stop must not wait for them");
            fixture.node.close();
            fixture.drain();
            assertEquals(3, fixture.failures.size());
            for (var failure : fixture.failures)
                assertEquals(
                        ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                        assertInstanceOf(ZLinkFrameworkException.class, failure).kind());
            assertTrue(fixture.order().isEmpty());
            fixture.endRead(1, false);
            fixture.endRead(0, false);
            fixture.drain();
            assertEquals(List.of(), fixture.entered);
            assertEquals(3, fixture.failures.size());
        }
    }

    /**
     * A source can still send without the Ready route after the Spot is Ready. Its next message can
     * carry that route, and it follows.
     */
    @Test
    void readyMessageFollowsTheColdMessageThatFoundTheSpotReady() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.sendCold("spot", 1);
            fixture.runUntilEntered(1);
            fixture.registered.get(3, TimeUnit.SECONDS);
            fixture.sendCold("spot", 2);
            fixture.sendReady("spot", 3);
            fixture.sendCold("spot", 4);
            fixture.sendReady("spot", 5);
            fixture.runUntilEntered(5);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), fixture.entered);
            assertEquals(List.of(), fixture.failures);
        }
    }

    /** The Ready authority is stored before the target registers the Spot. */
    @Test
    void messagesOfBothRoutesJoinAPendingActivationInArrivalOrder() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.ready = new CompletableFuture<>();
            fixture.sendCold("spot", 1);
            fixture.drain();
            fixture.register("spot");
            fixture.sendCold("spot", 2);
            fixture.sendReady("spot", 3);
            fixture.sendCold("spot", 4);
            fixture.sendReady("spot", 5);
            fixture.drain();
            assertEquals(List.of(), fixture.entered);
            fixture.ready.complete(null);
            fixture.runUntilEntered(5);
            fixture.registered.get(3, TimeUnit.SECONDS);
            assertEquals(List.of(1L, 2L, 3L, 4L, 5L), fixture.entered);
            assertEquals(List.of(), fixture.failures);
        }
    }

    /** The authority can be Ready while this target holds no Spot for it. */
    @Test
    void readyMessageThatStartsTheActivationEntersFirst() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.ready = new CompletableFuture<>();
            fixture.register("spot");
            fixture.sendReady("spot", 1);
            fixture.sendReady("spot", 2);
            fixture.sendCold("spot", 3);
            fixture.drain();
            assertEquals(List.of(), fixture.entered);
            fixture.ready.complete(null);
            fixture.runUntilEntered(3);
            assertEquals(List.of(1L, 2L, 3L), fixture.entered);
            assertEquals(List.of(), fixture.failures);
        }
    }

    @Test
    void coldMessageFollowsTheReadyMessageThatStillWaits() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.sendCold("spot", 1);
            fixture.runUntilEntered(1);
            fixture.registered.get(3, TimeUnit.SECONDS);
            fixture.holdAuthority = true;
            fixture.sendReady("spot", 2);
            fixture.sendCold("spot", 3);
            fixture.drain();
            assertEquals(List.of(1L), fixture.entered);
            fixture.endRead(0, false);
            fixture.runUntilEntered(3);
            assertEquals(List.of(1L, 2L, 3L), fixture.entered);
            assertTrue(fixture.order().isEmpty());
        }
    }

    /** 01-execution/03-cancellation-and-shutdown §5. */
    @Test
    void requestThatExpiresBehindAnEarlierReadIsRefusedInItsTurn() throws Exception {
        try (var fixture = new Fixture()) {
            fixture.sendCold("spot", 1);
            fixture.runUntilEntered(1);
            fixture.registered.get(3, TimeUnit.SECONDS);
            fixture.holdAuthority = true;
            fixture.sendReady("spot", 2);
            fixture.sendCold("spot", 3);
            fixture.expiry = new IllegalStateException("deadline");
            fixture.sendReady("spot", 4);
            fixture.endRead(1, false);
            fixture.endRead(0, false);
            fixture.runUntilEntered(3);
            assertEquals(List.of(1L, 2L, 4L), fixture.entered);
            assertEquals(List.of(fixture.expiry), fixture.failures);
        }
    }

    /** Without its own permit, a message that waited would queue behind later ones for another. */
    @Test
    void waitingMessageKeepsItsPermitUntilItEnters() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(ZLinkProcessExecutionLanes.applicationLane())) {
            fixture.register("spot");
            fixture.holdAuthority = true;
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 1));
            assertEquals(1, jobs.snapshot().queuedApplicationJobs());
            fixture.endRead(0, false);
            assertTrue(fixture.permitOnEntry.get(3, TimeUnit.SECONDS));
        }
    }

    /** 01-execution/04-application-job-queue-and-backpressure §3 and §6. */
    @Test
    void receivingResumesOnceTheReadsOfTheWaitingMessagesEnd() throws Exception {
        try (var jobs =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(2),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                ZLinkApplicationJobQueue.DEFAULT_PAUSE_THRESHOLD_PERCENT,
                                ZLinkApplicationJobQueue.DEFAULT_RESUME_THRESHOLD_PERCENT,
                                2 * ZLinkApplicationJobQueue.JOB_OVERHEAD_BYTES);
                var fixture = new Fixture(ZLinkProcessExecutionLanes.applicationLane())) {
            var peers = new LinkedBlockingQueue<ReceiveFlowState>();
            jobs.registerReceiveFlowTarget(peers::add);
            assertEquals(ReceiveFlowState.RUNNING, peers.poll());
            fixture.register("spot");
            fixture.holdAuthority = true;
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 1));
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 2));
            assertEquals(ReceiveFlowState.PAUSED, peers.poll());
            var next = jobs.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture();
            assertFalse(next.isDone(), "the waiting messages use the whole job memory");
            fixture.endRead(1, false);
            fixture.endRead(0, false);
            next.get(3, TimeUnit.SECONDS).abandonReservation();
            assertEquals(ReceiveFlowState.RUNNING, peers.poll(3, TimeUnit.SECONDS));
        }
    }

    /** 06-spot-address-messaging §5. */
    @Test
    void readThatEndsAfterTheLimitOfItsMessageChangesNothing() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(ZLinkProcessExecutionLanes.applicationLane())) {
            fixture.node.setDefaultRequestTimeout(Duration.ofMillis(200));
            fixture.register("spot");
            fixture.holdAuthority = true;
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 1));
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 2));
            assertEquals(2, jobs.snapshot().queuedApplicationJobs());
            fixture.endRead(1, false);
            assertTrue(fixture.permitOnEntry.get(3, TimeUnit.SECONDS));
            fixture.endRead(0, false);
            fixture.holdAuthority = false;
            fixture.permitOnEntry = new CompletableFuture<>();
            fixture.withPermit(jobs, () -> fixture.sendReady("spot", 3));
            assertTrue(fixture.permitOnEntry.get(3, TimeUnit.SECONDS));
            assertEquals(1, fixture.failures.size());
            assertEquals(
                    ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                    assertInstanceOf(ZLinkFrameworkException.class, fixture.failures.getFirst())
                            .kind());
            var settled = new CompletableFuture<Void>();
            ZLinkProcessExecutionLanes.applicationLane().execute(() -> settled.complete(null));
            settled.get(3, TimeUnit.SECONDS);
            assertEquals(List.of(2L, 3L), fixture.entered);
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            assertTrue(fixture.order().isEmpty());
        }
    }

    /** 01-execution/04-application-job-queue-and-backpressure §3. */
    @Test
    void messageThatTheActivationRetainsReturnsItsPermit() throws Exception {
        try (var jobs = jobQueue();
                var fixture = new Fixture(ZLinkProcessExecutionLanes.applicationLane())) {
            fixture.ready = new CompletableFuture<>();
            fixture.withPermit(jobs, () -> fixture.sendCold("spot", 1));
            assertFalse(fixture.permitInActivation.get(3, TimeUnit.SECONDS));
            assertEquals(0, jobs.snapshot().queuedApplicationJobs());
            fixture.ready.complete(null);
        }
    }

    private static ZLinkApplicationJobQueue jobQueue() {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.empty(),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
    }

    /** A target whose reads and application lane the test drives. */
    private static final class Fixture implements AutoCloseable {
        final RoutingId rid = RoutingId.from("arrival-order");
        final LinkedBlockingQueue<Runnable> tasks = new LinkedBlockingQueue<>();
        final List<CompletableFuture<RuntimeException>> authorityReads =
                new CopyOnWriteArrayList<>();
        final List<CompletableFuture<Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>>
                sourceReads = new CopyOnWriteArrayList<>();
        final List<Long> entered = new CopyOnWriteArrayList<>();
        final List<Throwable> failures = new CopyOnWriteArrayList<>();
        final CompletableFuture<Void> registered = new CompletableFuture<>();
        volatile CompletableFuture<Boolean> permitOnEntry = new CompletableFuture<>();
        final CompletableFuture<Boolean> permitInActivation = new CompletableFuture<>();
        final Context context = Zlink.createContext();
        final ZLinkJavaRawMeshNode node;
        final ZLinkJavaRawSpotNode target;
        CompletableFuture<Void> ready = CompletableFuture.completedFuture(null);
        boolean holdAuthority;
        boolean holdSource;
        boolean refuseDispatch;
        RuntimeException expiry;

        Fixture() {
            this(null);
        }

        Fixture(Executor application) {
            node =
                    ZLinkJavaRawMeshNodeTesting.create(
                            "arrival-order",
                            new ZLinkJavaRawServicePort(context),
                            null,
                            null,
                            null,
                            Map.of(),
                            application == null ? this::execute : application);
            node.setRoutingId(rid);
            node.setPeerAuthorityResolver(
                    (mesh, source, generation) -> {
                        if (!holdSource) return CompletableFuture.completedFuture(source());
                        var read =
                                new CompletableFuture<
                                        Optional<ZLinkInternalMeshNode.PeerAuthorityFence>>();
                        sourceReads.add(read);
                        return read;
                    });
            target = (ZLinkJavaRawSpotNode) node.spotNode();
            target.setSpotAdmissionResolver(
                    (spot, generation, intent, present, route) -> {
                        if (!holdAuthority) return CompletableFuture.completedFuture(null);
                        var read = new CompletableFuture<RuntimeException>();
                        authorityReads.add(read);
                        return read;
                    });
            target.setInstanceSpotActivationValidator(
                    envelope ->
                            CompletableFuture.completedFuture(
                                    new ZLinkAuthorityMissing(Instant.now())));
            target.registerInstanceSpotType("room", new Room());
        }

        ZLinkIngressOrder<?> order() {
            return node.instanceSpotIngressOrder;
        }

        void register(String spotId) {
            target.registerInstanceSpotAuthority("room", route(spotId));
            if (ready.isDone()) registered.complete(null);
        }

        void sendReady(String spotId, long operation) {
            send(route(spotId), operation);
        }

        void sendCold(String spotId, long operation) {
            send(
                    new ZLinkServiceM6BWireCodec.InstanceColdActivation(
                            rid, 1, spotId, "arrival-order", "room", "1", Long.MAX_VALUE),
                    operation);
        }

        private void send(ZLinkServiceM6BWireCodec.InstanceRoute route, long operation) {
            assertTrue(
                    target.enqueueRemoteInstanceSpot(
                            rid,
                            new ZLinkServiceM6BWireCodec.InstanceSpotMessage(
                                    route, true, 1, rid, null, false, 7, operation, null),
                            MetadataFrame.getDefaultInstance(),
                            List.of(Message.from(new byte[] {1})),
                            null,
                            reply -> reply.forEach(Message::close),
                            failures::add));
        }

        void endRead(int index, boolean sourceRead) {
            if (sourceRead) sourceReads.get(index).complete(source());
            else authorityReads.get(index).complete(null);
        }

        void withPermit(ZLinkApplicationJobQueue jobs, Runnable arrival) {
            var permit = jobs.reserveAvailable(ZLinkApplicationJobQueue.Origin.REMOTE);
            try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
                arrival.run();
            } finally {
                permit.abandonReservation();
            }
        }

        void execute(Runnable task) {
            if (refuseDispatch) throw new RejectedExecutionException("controlled refusal");
            tasks.add(task);
        }

        void runNext() {
            tasks.remove().run();
        }

        /** Runs what the arrivals and ended reads have scheduled. */
        void drain() {
            Runnable task;
            while ((task = tasks.poll()) != null) task.run();
        }

        /** Also follows the turns of the state lane, which run on their own threads. */
        void runUntilEntered(int count) throws InterruptedException {
            while (entered.size() < count) {
                var task = tasks.poll(3, TimeUnit.SECONDS);
                assertNotNull(task, () -> "entered " + entered + ", failed " + failures);
                task.run();
            }
        }

        private Optional<ZLinkInternalMeshNode.PeerAuthorityFence> source() {
            return Optional.of(new ZLinkInternalMeshNode.PeerAuthorityFence(rid, 1, "owner", 1));
        }

        private ZLinkServiceM6BWireCodec.InstanceRouteFence route(String spotId) {
            return new ZLinkServiceM6BWireCodec.InstanceRouteFence(
                    rid, 1, spotId, 1, "owner", 1, 1, "version");
        }

        @Override
        public void close() {
            node.close();
            drain();
            context.close();
        }

        /** Registers a Spot and opens its queue in the steps of the Spot runtime. */
        private final class Room implements ZLinkInternalMeshNode.InstanceSpotActivationHandler {
            @Override
            public CompletionStage<Void> activate(
                    String type,
                    ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                    ZLinkBackendSpot spot) {
                throw new AssertionError("the first message was not offered");
            }

            @Override
            public RuntimeException expiryRefusal(boolean request, long deadlineUnixMs) {
                return expiry;
            }

            @Override
            public CompletionStage<ZLinkServiceM6BWireCodec.InstanceRouteFence> reserve(
                    ZLinkInstanceActivationRequest envelope, ZLinkAuthorityReadResult authority) {
                return CompletableFuture.completedFuture(route(envelope.targetSpotId()));
            }

            @Override
            public CompletionStage<Void> activate(
                    String type,
                    ZLinkServiceM6BWireCodec.InstanceRouteFence route,
                    ZLinkBackendSpot spot,
                    long deadlineUnixMs,
                    BiFunction<ZLinkBackendSpot, CompletableFuture<Void>, CompletionStage<Void>>
                            enqueueFirst,
                    boolean request,
                    JoinAdmission admitJoined) {
                permitInActivation.complete(
                        ZLinkApplicationJobContext.hasTransferableQueuedOwnership());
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
                                return enter(received);
                            }
                        });
                return ready.thenCompose(
                        ignored -> {
                            enqueueFirst.apply(spot, new CompletableFuture<>());
                            Supplier<CompletionStage<Void>> open =
                                    () -> CompletableFuture.completedFuture(null);
                            return admitJoined.admit(() -> registered.complete(null), open);
                        });
            }

            @Override
            public CompletionStage<Void> admitExisting(
                    ZLinkServiceM6BWireCodec.InstanceRouteFence current,
                    ZLinkServiceM6BWireCodec.InstanceSpotMessage message,
                    ZLinkBackendReceived received,
                    Predicate<ZLinkServiceM6BWireCodec.InstanceRouteFence> stageIngress) {
                if (!registered.isDone()) return null;
                permitOnEntry.complete(ZLinkApplicationJobContext.hasTransferableQueuedOwnership());
                return enter(received);
            }

            private CompletionStage<Void> enter(ZLinkBackendReceived received) {
                entered.add(received.activationMessage().orElseThrow().operationLow());
                received.close();
                return CompletableFuture.completedFuture(null);
            }
        }
    }
}
