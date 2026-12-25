/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.testsupport.JfrAllocations;
import systems.zlink.internal.ContractAccess;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.Future;
import java.util.concurrent.TimeUnit;

/**
 * Behavioral and allocation/contention budget tests for C13: lock-free {@link
 * ZLinkMeshDrainCoordinator} and zero-allocation scheduling lock in {@link
 * ZLinkApplicationExecutionScheduler}.
 */
public final class ZLinkServerSchedulerLockBudgetTest {
    private static final int SAMPLES = 1000;

    @Test
    void tryAcquireAndReleaseMatchClaimBarrierContract() {
        var coordinator = new ZLinkMeshDrainCoordinator(List.of("channels"));
        assertTrue(coordinator.tryAcquire("channels"));
        var claim = coordinator.tryClaim("channels");
        assertTrue(claim != null);
        var barrier = coordinator.sealAndAwaitZero("channels").toCompletableFuture();
        assertTrue(coordinator.isSealed("channels"));
        assertEquals(false, coordinator.tryAcquire("channels"));
        assertEquals(null, coordinator.tryClaim("channels"));
        assertEquals(false, barrier.isDone());
        claim.close();
        claim.close(); // idempotent
        assertEquals(false, barrier.isDone());
        coordinator.release("channels");
        assertTrue(barrier.isDone());
    }

    @Test
    void enqueueClientServerAllocatesNoClaimAndNoListInsideSchedulerLock() throws Exception {
        JfrAllocations.runInChild(SchedulerAllocationFixture.class);
    }

    @Test
    void meshDrainCoordinatorHasNoMonitorContentionUnderConcurrentClaims() throws Exception {
        var coordinator = new ZLinkMeshDrainCoordinator(List.of("channels"));
        Path file = Files.createTempFile("zlink-drain-monitors-", ".jfr");
        try {
            long meshStateMonitors = 0;
            try (Recording recording = new Recording()) {
                recording.enable("jdk.JavaMonitorEnter").withThreshold(Duration.ZERO);
                recording.start();
                try (ExecutorService pool = Executors.newFixedThreadPool(4)) {
                    var start = new CountDownLatch(1);
                    List<Future<?>> futures = new ArrayList<>();
                    for (int t = 0; t < 4; t++) {
                        futures.add(
                                pool.submit(
                                        () -> {
                                            try {
                                                start.await();
                                            } catch (InterruptedException e) {
                                                Thread.currentThread().interrupt();
                                                return;
                                            }
                                            for (int i = 0; i < 20_000; i++) {
                                                var claim = coordinator.tryClaim("channels");
                                                if (claim != null) {
                                                    claim.close();
                                                }
                                            }
                                        }));
                    }
                    start.countDown();
                    for (var future : futures) {
                        future.get(10, TimeUnit.SECONDS);
                    }
                } finally {
                    recording.stop();
                    recording.dump(file);
                }
            }
            try (var reader = new RecordingFile(file)) {
                while (reader.hasMoreEvents()) {
                    var event = reader.readEvent();
                    if (!event.getEventType().getName().equals("jdk.JavaMonitorEnter")) continue;
                    String monitorClass = event.getClass("monitorClass").getName();
                    if (monitorClass.startsWith(ZLinkMeshDrainCoordinator.class.getName())) {
                        meshStateMonitors++;
                    }
                }
            }
            System.out.printf("DRAIN_CONTENTION meshStateMonitors=%d%n", meshStateMonitors);
            assertEquals(
                    0L,
                    meshStateMonitors,
                    "ZLinkMeshDrainCoordinator must not enter monitors under contention");
            var barrier = coordinator.sealAndAwaitZero("channels").toCompletableFuture();
            assertTrue(barrier.isDone());
        } finally {
            Files.deleteIfExists(file);
        }
    }

    public static final class SchedulerAllocationFixture {
        public static void main(String[] args) throws Exception {
            var options = new ZLinkDispatchOptionsRegistration();
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            try (ExecutorService workers = Executors.newFixedThreadPool(2);
                    var queue =
                            new ZLinkApplicationJobQueue(
                                    ZLinkApplicationJobQueueProfile.BALANCED,
                                    OptionalLong.of(256),
                                    new ZLinkApplicationJobQueue.ProcessorCandidates(
                                            2, null, null, 2))) {
                var registry = new ZLinkChannelDispatchRegistry(workers, workers, 2);
                registry.registerClientServer(
                        "orders",
                        Map.of(
                                "SampleSend",
                                new ChannelSendHandlerRegistration(
                                        NoopSendHandler.class,
                                        SamplePayload.class,
                                        "SampleSend",
                                        List.of())),
                        Map.of());
                var invoker =
                        new ZLinkChannelHandlerInvoker(
                                new ZLinkJsonMessageSerializer(),
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                workers,
                                List.of());
                var dispatcher =
                        new ZLinkChannelMessageDispatcher(
                                registry, invoker, reporter, errors.flow());
                // Warmup 100 messages.
                var warmup = new CountDownLatch(100);
                NoopSendHandler.latch = warmup;
                for (int i = 0; i < 100; i++) {
                    Received rec = singlePartSend(encodedSend("orders", "SampleSend"));
                    var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                    if (!dispatcher.dispatchClientServerRaw("orders", rec, permit)) {
                        permit.abandonReservation();
                    }
                }
                warmup.await(5, TimeUnit.SECONDS);
                // Warm up ZLinkRuntimeMetrics.<clinit> before JFR recording: under spec 04 §6,
                // crossing PAUSED runs inline inside offerClientServer() during the 1000-msg run.
                systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics
                        .publishApplicationJobQueuePressure(queue.pressureMetrics());

                // Pre-encode SAMPLES records so only enqueue/schedule allocations are counted.
                var done = new CountDownLatch(SAMPLES);
                NoopSendHandler.latch = done;
                List<Received> records = new ArrayList<>(SAMPLES);
                for (int i = 0; i < SAMPLES; i++) {
                    records.add(singlePartSend(encodedSend("orders", "SampleSend")));
                }
                List<JfrAllocations.Event> events =
                        JfrAllocations.record(
                                () -> {
                                    for (Received rec : records) {
                                        var permit =
                                                queue.acquireBlocking(
                                                        ZLinkApplicationJobQueue.Origin.REMOTE);
                                        if (!dispatcher.dispatchClientServerRaw(
                                                "orders", rec, permit)) {
                                            permit.abandonReservation();
                                        }
                                    }
                                    done.await(10, TimeUnit.SECONDS);
                                });
                long claimAllocs =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type()
                                                .equals(
                                                        ZLinkMeshDrainCoordinator.Claim.class
                                                                .getName()));
                long listInOffer =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().equals(ArrayList.class.getName())
                                                && e.passesThrough(
                                                        ZLinkApplicationExecutionScheduler.Owner
                                                                .class
                                                                .getName(),
                                                        "offerClientServer"));
                long futureInEnqueue =
                        JfrAllocations.count(
                                events,
                                e ->
                                        e.type().equals(CompletableFuture.class.getName())
                                                && e.passesThrough(
                                                        ZLinkChannelDispatchRegistry.class
                                                                .getName(),
                                                        "enqueueClientServer"));
                System.out.printf(
                        "SCHEDULER_COUNTS samples=%d claimAllocs=%d listInOffer=%d"
                                + " futureInEnqueue=%d%n",
                        SAMPLES, claimAllocs, listInOffer, futureInEnqueue);
                assertEquals(0, claimAllocs, "enqueueClientServer must allocate 0 Claim objects");
                assertEquals(0, listInOffer, "offerClientServer must allocate 0 ArrayList objects");
                assertEquals(0, futureInEnqueue, "enqueueClientServer must allocate 0 Futures");
                assertEquals(0, queue.snapshot().permitsInUse());
            }
        }
    }

    private static Message encodedSend(String channel, String packetName) {
        return ZLinkChannelEnvelope.encodeRecord(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                channel,
                                packetName,
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from("{\"text\":\"hi\"}"))
                .getFirst();
    }

    private static Received singlePartSend(Message part) {
        Received rec = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec, RoutingId.from("client").toBytes(), part, 0L, false, null, null);
        return rec;
    }

    public record SamplePayload(String text) {}

    public static final class NoopSendHandler implements ZLinkSendHandler<SamplePayload> {
        static CountDownLatch latch;

        @Override
        public CompletionStage<Void> handle(SamplePayload message, ZLinkMessageContext context) {
            latch.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }
}
