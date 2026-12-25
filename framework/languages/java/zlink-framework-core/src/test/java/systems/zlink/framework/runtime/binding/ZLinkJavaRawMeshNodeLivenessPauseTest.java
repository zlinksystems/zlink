package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;
import zlink.framework.service.v1.ServiceWireV1.ServiceRecord.CommandCase;

import java.time.Duration;
import java.util.List;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.BooleanSupplier;

final class ZLinkJavaRawMeshNodeLivenessPauseTest {
    @Test
    void batchLimitRotationKeepsPauseActiveUntilDrained() throws Exception {
        try (var context = Zlink.createContext();
                var node =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-batch",
                                System::currentTimeMillis,
                                () -> 0L,
                                Duration.ofMillis(100),
                                Duration.ofMillis(300))) {
            var peer = RoutingId.from("peer-a");
            node.livenessForTest().admit(peer, "conn-1", 0L);
            node.livenessForTest().pauseAll(0L);
            assertTrue(node.livenessForTest().isReceivePaused());

            int limit = 64; // spec 05 §4 common batch limit (MAX_INGRESS_BATCH)
            var remaining = new AtomicInteger(limit + 1);
            var owned = new java.util.ArrayList<Received>();
            node.pumpClaimForTest(
                    () -> {
                        if (remaining.getAndDecrement() <= 0) {
                            return null;
                        }
                        return helloClaim(peer, owned);
                    });

            // First rotation hits the batch limit (64) without draining the socket.
            node.drainIngressBatchForTest(null);
            assertTrue(
                    node.livenessForTest().isReceivePaused(),
                    "rotation ending at batch limit must keep liveness pause active");

            // Next rotation drains the last record and hits null (empty).
            node.drainIngressBatchForTest(null);
            assertFalse(
                    node.livenessForTest().isReceivePaused(),
                    "draining the socket to empty must end liveness pause");
            assertEquals(0, remaining.get() + 1);
        }
    }

    @Test
    void pauseEndsWithoutAReadableSignalWhenTheBatchLimitTookTheLastRecord() throws Exception {
        try (var context = Zlink.createContext();
                var node =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-last-record",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofMillis(100),
                                Duration.ofMillis(300))) {
            // The limit ended the previous rotation and the ROUTER has nothing left to signal.
            node.livenessForTest().pauseAll(System.nanoTime());
            node.setRoutingId(RoutingId.from("pause-last-record"));
            node.setBind("inproc://pause-last-record-" + UUID.randomUUID());
            node.start();

            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (node.livenessForTest().isReceivePaused()) {
                assertTrue(System.nanoTime() < until, "the pause must end by reading the ROUTER");
                Thread.sleep(5);
            }
        }
    }

    @Test
    void pauseEndsWithoutAReadableSignalWhenTheLastRecordUsedTheLastPermit() throws Exception {
        String endpoint = "inproc://pause-last-permit-" + UUID.randomUUID();
        var peer = RoutingId.from("pause-last-permit-source");
        try (var context = Zlink.createContext();
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                4096L);
                // No probe is due during the test, and the DEALER sends nothing but its HELLO.
                var node =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-batch",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofSeconds(30),
                                Duration.ofSeconds(90));
                var source = context.createDealerSocket()) {
            node.setApplicationJobQueue(queue);
            node.setRoutingId(RoutingId.from("pause-last-permit-target"));
            node.setBind(endpoint);
            node.start();
            source.setRoutingId(peer);
            source.connect(endpoint);
            await(
                    () -> node.observePeerRoute(peer).selectedGeneration() != 0,
                    "the target must have the route of the source");
            // One queued job reaches the memory limit.
            try (var first = acquire(queue);
                    var second = acquire(queue)) {
                first.queued();
                // The limit also stops the source. The HELLO stands for a record sent before that.
                node.router.options().receiveFlowState(ReceiveFlowState.RUNNING);
                try (var hello = Message.from(helloHead(peer))) {
                    source.send().message(hello).submit_sync();
                }
                await(
                        () -> node.livenessForTest().isReceivePaused(),
                        "waiting for a permit must pause receive");

                // On the pump, so that the read granted here finds no permit after its record.
                node.pumpForTest()
                        .execute(
                                () -> {
                                    first.close();
                                    second.queued();
                                });
                node.signalReceiveOwnerForTest();
                await(
                        () -> node.port.inStateLane(() -> node.topology.peer(peer).isPresent()),
                        "the granted permit must read the last record");
                assertTrue(
                        node.livenessForTest().isReceivePaused(),
                        "the pause must last until the ROUTER is read until empty");
            }

            await(
                    () -> !node.livenessForTest().isReceivePaused(),
                    "the pause must end by reading the ROUTER");
        }
    }

    @Test
    void realSocketPausePastDeadlineKeepsPeerAliveAndDeliversAllQueuedRecordsOnce()
            throws Exception {
        String targetEndpoint = "inproc://liveness-pause-target-" + UUID.randomUUID();
        var sourceRid = RoutingId.from("pause-source");
        var targetRid = RoutingId.from("pause-target");
        Set<String> seen = ConcurrentHashMap.newKeySet();
        var duplicates = new AtomicInteger();
        int messageCount = 5;
        var allDelivered = new CountDownLatch(messageCount);
        var disconnected = new CountDownLatch(1);

        try (var context = Zlink.createContext();
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                8192L);
                var source =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-mesh",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofMillis(300),
                                Duration.ofSeconds(1));
                var target =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-mesh",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofMillis(300),
                                Duration.ofSeconds(1))) {
            target.setApplicationReceiver(
                    new ZLinkMeshApplicationReceiver() {
                        @Override
                        public void accept(ZLinkMeshDispatchRecord record) {
                            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                            try (record) {
                                String body = record.parts().getFirst().toUtf8String();
                                if (!seen.add(body)) {
                                    duplicates.incrementAndGet();
                                }
                                allDelivered.countDown();
                            }
                        }

                        @Override
                        public CompletionStage<Integer> submitLocalNodeSend(
                                RoutingId rid, MetadataFrame metadata, List<Message> parts) {
                            return CompletableFuture.completedFuture(0);
                        }
                    });
            target.setApplicationJobQueue(queue);
            source.setRoutingId(sourceRid);
            target.setRoutingId(targetRid);
            source.setBind("inproc://pause-source-" + UUID.randomUUID());
            target.setBind(targetEndpoint);
            source.start();
            target.start();

            var ready = new CompletableFuture<Void>();
            try (var obs =
                    target.onPeerStateChanged(
                            sourceRid,
                            () -> {
                                if (target.observePeerRoute(sourceRid).ready()) {
                                    ready.complete(null);
                                }
                            },
                            disconnected::countDown)) {
                source.connectPeer(targetEndpoint, targetRid);
                ready.get(5, TimeUnit.SECONDS);
                awaitRoute(source, targetRid);

                // Hold memory at the 8192 B limit so the target pauses reading.
                var held =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .join();
                held.setPayloadBytes(2048L);
                held.queued();
                try {
                    for (int i = 0; i < messageCount; i++) {
                        try (var payload = Message.from("msg-" + i)) {
                            source.sendNode(
                                            targetRid,
                                            MetadataFrame.getDefaultInstance(),
                                            List.of(payload))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                        }
                    }
                    // Wait past the 1s peer timeout while target is paused on permit wait.
                    assertFalse(
                            disconnected.await(1800, TimeUnit.MILLISECONDS),
                            "paused peer must not time out while receive is waiting on permit");
                    assertTrue(target.observePeerRoute(sourceRid).ready());
                    assertEquals(0, seen.size());
                } finally {
                    held.close();
                }

                assertTrue(
                        allDelivered.await(5, TimeUnit.SECONDS),
                        "all queued records must arrive once reading resumes");
                assertEquals(messageCount, seen.size());
                assertEquals(0, duplicates.get());
                assertTrue(target.observePeerRoute(sourceRid).ready());
                assertEquals(0, queue.queuedApplicationJobs());
                assertEquals(0, queue.jobMemoryBytes());
            }
        }
    }

    @Test
    void realSocketDisconnectEventRemovesPeerImmediatelyWhilePaused() throws Exception {
        String targetEndpoint = "inproc://liveness-pause-disc-" + UUID.randomUUID();
        var sourceRid = RoutingId.from("pause-disc-source");
        var targetRid = RoutingId.from("pause-disc-target");
        var disconnected = new CountDownLatch(1);

        try (var context = Zlink.createContext();
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(4),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                8192L);
                var target =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "pause-disc",
                                System::currentTimeMillis,
                                System::nanoTime,
                                Duration.ofSeconds(5),
                                Duration.ofSeconds(15))) {
            target.setApplicationJobQueue(queue);
            target.setRoutingId(targetRid);
            target.setBind(targetEndpoint);
            target.start();
            var ready = new CompletableFuture<Void>();
            try (var obs =
                    target.onPeerStateChanged(
                            sourceRid,
                            () -> {
                                if (target.observePeerRoute(sourceRid).ready()) {
                                    ready.complete(null);
                                } else if (ready.isDone()) {
                                    disconnected.countDown();
                                }
                            },
                            disconnected::countDown)) {
                var held =
                        queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                                .toCompletableFuture()
                                .join();
                held.setPayloadBytes(2048L);
                try {
                    try (var source =
                            new ZLinkJavaRawMeshNode(
                                    context,
                                    "pause-disc",
                                    System::currentTimeMillis,
                                    System::nanoTime,
                                    Duration.ofSeconds(5),
                                    Duration.ofSeconds(15))) {
                        source.setRoutingId(sourceRid);
                        source.setBind("inproc://pause-disc-src-" + UUID.randomUUID());
                        source.start();
                        source.connectPeer(targetEndpoint, targetRid);
                        ready.get(5, TimeUnit.SECONDS);
                        awaitRoute(source, targetRid);

                        held.queued();
                        // Send one message to force target into permit wait.
                        try (var payload = Message.from("trigger")) {
                            source.sendNode(
                                            targetRid,
                                            MetadataFrame.getDefaultInstance(),
                                            List.of(payload))
                                    .toCompletableFuture()
                                    .get(5, TimeUnit.SECONDS);
                        }
                        // Close source while target is paused on permit wait.
                    }
                    assertTrue(
                            disconnected.await(3, TimeUnit.SECONDS),
                            "disconnect event must remove peer promptly while paused");
                } finally {
                    held.close();
                }
            }
        }
    }

    private static ZLinkApplicationJobQueue.Permit acquire(ZLinkApplicationJobQueue queue) {
        return queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE).toCompletableFuture().join();
    }

    private static void await(BooleanSupplier condition, String message) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!condition.getAsBoolean()) {
            assertTrue(System.nanoTime() < until, message);
            Thread.sleep(5);
        }
    }

    /** A send is rejected until the sender has its own route, whatever the receiver sees. */
    private static void awaitRoute(ZLinkJavaRawMeshNode node, RoutingId peer) throws Exception {
        long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while (!node.observePeerRoute(peer).ready()) {
            assertTrue(System.nanoTime() < until, "the sender's route must become ready");
            Thread.sleep(5);
        }
    }

    private static ZLinkJavaRawMeshNode.ClaimedRecord helloClaim(
            RoutingId source, List<Received> owned) {
        byte[] head = helloHead(source);
        var received = new Received(source, new Message[] {Message.from(head)});
        owned.add(received);
        var inbound = new ZLinkJavaRawServicePort.Inbound(source, null, received);
        var record = ZLinkJavaRawMeshNodeTesting.record(head);
        return new ZLinkJavaRawMeshNode.ClaimedRecord(
                inbound, null, 0L, record.getCommandCase(), record, () -> {}, null);
    }

    private static byte[] helloHead(RoutingId source) {
        var descriptor =
                new ZLinkServiceNodeDescriptor(
                        "pause-batch",
                        source,
                        1,
                        1,
                        "inproc://" + source,
                        List.of(),
                        ZLinkServiceNodeDescriptor.State.SERVING,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        1,
                        List.of(ZLinkServiceNodeDescriptor.REQUIRED_CAPABILITY),
                        ZLinkServiceNodeDescriptor.ObjectRole.NONE,
                        1,
                        1,
                        0,
                        0,
                        0);
        return new ZLinkServiceM6AWireCodec()
                .encodeAdmission(CommandCase.HELLO.getNumber(), descriptor);
    }
}
