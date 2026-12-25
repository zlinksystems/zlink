package systems.zlink.framework.runtime.spots;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.charset.StandardCharsets;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.atomic.AtomicLong;

/**
 * Contract tests for Spot/Actor permit handoff, local Instance Spot admission, and STREAM-to-Actor
 * relay accounting under spec 04 §3.
 */
final class ZLinkSpotBackpressureContractTest {
    @Test
    void remoteHandoffReusesTransferablePermitWithoutDoubleCounting() {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(4),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0,
                        1024L * 1024L)) {
            var ingress =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            ingress.setPayloadBytes(100L);
            AtomicLong observedQueued = new AtomicLong(-1);
            AtomicLong observedMemory = new AtomicLong(-1);
            try (var scope = ZLinkApplicationJobContext.enter(ingress)) {
                assertTrue(ZLinkApplicationJobContext.hasTransferableQueuedOwnership());
                var ownership = ZLinkApplicationJobContext.transferToQueuedJob();
                observedQueued.set(queue.queuedApplicationJobs());
                observedMemory.set(queue.jobMemoryBytes());
                try (var queuedScope = ZLinkApplicationJobContext.enterQueued(ownership)) {
                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                }
            } finally {
                ingress.abandonReservation();
            }
            // Exactly one job was queued (4096 + 100 * 2 = 4296), never double-counted.
            assertEquals(1L, observedQueued.get());
            assertEquals(4096L + 200L, observedMemory.get());
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.jobMemoryBytes());
            assertEquals(0, queue.snapshot().permitsInUse());
        }
    }

    @Test
    void streamRelayToLocalActorIsNonWaitingAndCountsInUnpausableCombinedCount() {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0,
                        4096L)) {
            // Fill both memory limit AND effectiveLimit with one queued UNPAUSABLE job.
            var streamJob =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                            .toCompletableFuture()
                            .join();
            streamJob.setPayloadBytes(0L);
            streamJob.queued();
            assertEquals(1L, queue.unpausableInUse());
            assertEquals(4096L, queue.jobMemoryBytes());

            // A new STREAM receive must be blocked at effectiveLimit=1 and memory limit.
            assertNull(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE));

            // STREAM -> local Actor relay uses acquireImmediate(UNPAUSABLE): must not wait,
            // and must add to queued jobs, job memory, and unpausableInUse.
            var relay = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            relay.setPayloadBytes(50L);
            relay.queued();
            assertEquals(2L, queue.queuedApplicationJobs());
            assertEquals(2L, queue.unpausableInUse());
            assertEquals(2L * 4096L + 100L, queue.jobMemoryBytes());

            // New STREAM receives remain blocked until combined count drops below effectiveLimit.
            streamJob.close();
            assertEquals(1L, queue.unpausableInUse());
            assertNull(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE));

            relay.close();
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.unpausableInUse());
            assertEquals(0L, queue.jobMemoryBytes());

            // Now a new STREAM receive succeeds again.
            var next = queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            assertEquals(1L, queue.unpausableInUse());
            next.abandonReservation();
            assertEquals(0L, queue.unpausableInUse());
        }
    }

    @Test
    void localInstanceSpotPermitChargesMemoryAndReturnsOnCompletion() {
        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0,
                        1024L * 1024L)) {
            var published = new CompletableFuture<Void>();
            var observedQueued = new AtomicLong(-1);
            var observedMemory = new AtomicLong(-1);
            var stage =
                    queue.acquireAndPublish(
                            ZLinkApplicationJobQueue.Origin.LOCAL,
                            128L,
                            task -> {
                                task.run();
                                return CompletableFuture.completedFuture(null);
                            },
                            permit -> {
                                try (var scope = ZLinkApplicationJobContext.enter(permit)) {
                                    var ownership =
                                            ZLinkApplicationJobContext.transferToQueuedJob();
                                    observedQueued.set(queue.queuedApplicationJobs());
                                    observedMemory.set(queue.jobMemoryBytes());
                                    try (var q =
                                            ZLinkApplicationJobContext.enterQueued(ownership)) {
                                        ZLinkApplicationJobContext
                                                .beforeFirstApplicationInstruction();
                                    }
                                } finally {
                                    permit.abandonReservation();
                                }
                                published.complete(null);
                                return published;
                            });
            stage.toCompletableFuture().join();
            assertEquals(1L, observedQueued.get());
            assertEquals(4096L + 256L, observedMemory.get());
            assertEquals(0L, queue.queuedApplicationJobs());
            assertEquals(0L, queue.jobMemoryBytes());
            assertEquals(0L, queue.unpausableInUse());
        }
    }

    @Test
    void relayBytesUsesAcceptedRecordSizeWithoutDoubleCountingPayload() {
        byte[] body = "relay-payload-body".getBytes(StandardCharsets.UTF_8);
        byte[] encodedRecord = new byte[body.length + 64];
        var accepted =
                new ZLinkServiceFrozenRecordCodec.WireRecord(
                        zlink.framework.service.v1.ServiceWireV1.FrozenRecord.getDefaultInstance(),
                        encodedRecord);
        try (var payload = Message.from(body);
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                1024L * 1024L)) {
            long relayBytes = ZLinkSpotRuntime.relayJobBytes(accepted, payload);
            assertEquals(encodedRecord.length, relayBytes);
            var permit = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.UNPAUSABLE);
            permit.setPayloadBytes(relayBytes);
            permit.queued();
            assertEquals(4096L + 2L * encodedRecord.length, queue.jobMemoryBytes());
            permit.close();

            // When no accepted record was encoded, fall back to payload.size().
            assertEquals(body.length, ZLinkSpotRuntime.relayJobBytes(null, payload));
            assertEquals(0L, queue.jobMemoryBytes());
        }
    }

    @Test
    void localPublishAndSubscriptionFanoutIncludeTopicUtf8Length() {
        String topic = "채팅.방.\uD83D\uDE80";
        int expectedTopicBytes = topic.getBytes(StandardCharsets.UTF_8).length;
        assertEquals(expectedTopicBytes, ZLinkReceiveBatchBudget.utf8Length(topic));
        byte[] body = "hello".getBytes(StandardCharsets.UTF_8);
        try (var part = Message.from(body);
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                1024L * 1024L)) {
            var message =
                    new ZLinkBackendTopicMessage(
                            Optional.of(RoutingId.from("pub-node")),
                            "events",
                            topic,
                            MetadataFrame.getDefaultInstance(),
                            List.of(part));
            long topicBytes = SpotActivationBase.topicJobBytes(message);
            assertEquals(
                    ZLinkReceiveBatchBudget.bytesOf(
                            List.of(part), message.applicationMetadataSize(), expectedTopicBytes),
                    topicBytes);
            var permit = queue.acquireImmediate(ZLinkApplicationJobQueue.Origin.LOCAL);
            permit.setPayloadBytes(topicBytes);
            permit.queued();
            assertEquals(4096L + 2L * topicBytes, queue.jobMemoryBytes());
            permit.close();
            assertEquals(0L, queue.jobMemoryBytes());
        }
    }
}
