package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshApplicationReceiver;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshDispatchRecord;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceLivenessRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceTopologyRegistry;
import systems.zlink.framework.testsupport.ChildJvm;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.nio.file.Files;
import java.nio.file.Path;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;

/** Counts actual ingress allocations, independently of object layout and TLAB sampling. */
public final class ZLinkJavaIngressAllocationTest {
    private static final int REQUESTS = 1000;
    private static final int PAYLOAD_BYTES = 1024;
    private static final int WARMUP = 200;
    private static final Duration REQUEST_TIMEOUT = Duration.ofSeconds(5);
    private static volatile Object observedAllocation;

    @Test
    void ingressAllocatesOnlyItsRecordAndLaneInvocation() throws Exception {
        runIsolated(ZLinkJavaIngressAllocationTest.class);
    }

    static void runIsolated(Class<?> mainClass) throws Exception {
        ChildJvm.runInJvm(
                mainClass,
                List.of(
                        "-XX:-UseTLAB",
                        "-XX:-DoEscapeAnalysis",
                        "-XX:ActiveProcessorCount=2",
                        "-XX:FlightRecorderOptions=stackdepth=128"));
    }

    public static void main(String[] args) throws Exception {
        Path recordingPath = Files.createTempFile("zlink-ingress-", ".jfr");
        try {
            exercise(recordingPath);
            long records = 0;
            long attempts = 0;
            long portObjects = 0;
            long resumeCallbacks = 0;
            long byteIterators = 0;
            long managementIterators = 0;
            long managementCallbacks = 0;
            long managementDurations = 0;
            long closeIterators = 0;
            long sourceTurns = 0;
            long portOptionals = 0;
            long controlOptionals = 0;
            try (var events = new RecordingFile(recordingPath)) {
                while (events.hasMoreEvents()) {
                    var event = events.readEvent();
                    assertTrue(
                            !event.getEventType().getName().equals("jdk.DataLoss"),
                            "allocation recording must not lose events");
                    if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB"))
                        continue;
                    String allocated = event.getClass("objectClass").getName();
                    if (!(allocated.startsWith("systems.zlink.framework.runtime.binding.")
                            || allocated.startsWith(
                                    ZLinkServiceTopologyRegistry.class.getName() + "$$Lambda")
                            || allocated.equals("systems.zlink.contracts.messaging.Received")
                            || allocated.equals("java.time.Duration")
                            || allocated.equals(Optional.class.getName())
                            || allocated.endsWith("$Itr")
                            || allocated.endsWith("$ListItr")
                            || allocated.endsWith("$KeyIterator"))) continue;
                    var stack = event.getStackTrace();
                    if (stack == null) continue;
                    boolean receive = false;
                    boolean bytes = false;
                    String firstFrameworkMethod = null;
                    String firstApplicationOwner = null;
                    for (var frame : stack.getFrames()) {
                        var method = frame.getMethod();
                        String owner = method.getType().getName();
                        if (firstApplicationOwner == null
                                && !owner.startsWith("java.")
                                && !owner.startsWith("jdk.")
                                && !owner.startsWith("sun.")) firstApplicationOwner = owner;
                        if (firstFrameworkMethod == null
                                && owner.startsWith("systems.zlink.framework."))
                            firstFrameworkMethod = method.getName();
                        if (owner.equals(ZLinkJavaRawServicePort.class.getName())
                                && method.getName().equals("receiveNow")) receive = true;
                        if (owner.equals(ZLinkJavaRawMeshNode.class.getName())) {
                            bytes |= method.getName().equals("retainedBytes");
                        }
                    }
                    if (allocated.equals(Optional.class.getName())) {
                        if (ZLinkJavaRawServicePort.class.getName().equals(firstApplicationOwner))
                            portOptionals++;
                        if (ZLinkJavaIngressAllocationTest.class
                                .getName()
                                .equals(firstApplicationOwner)) controlOptionals++;
                    }
                    if (receive) {
                        if (allocated.equals("systems.zlink.contracts.messaging.Received"))
                            attempts++;
                        if (allocated.equals(ZLinkJavaRawServicePort.Inbound.class.getName()))
                            records++;
                        if (allocated.startsWith(ZLinkJavaRawServicePort.class.getName()))
                            portObjects++;
                    }
                    if ("drainIngressBatch".equals(firstFrameworkMethod)
                            && allocated.startsWith(ZLinkJavaRawMeshNode.class.getName())
                            && allocated.contains("$$Lambda")) resumeCallbacks++;
                    if (bytes && allocated.endsWith("$Itr")) byteIterators++;
                    // A topology lane call outside the receive turn allocates its turn closure.
                    if (allocated.startsWith(
                            ZLinkServiceTopologyRegistry.class.getName() + "$$Lambda"))
                        sourceTurns++;
                    if ("tickLiveness".equals(firstFrameworkMethod)
                            && allocated.endsWith("$ListItr")) managementIterators++;
                    if ("tickLiveness".equals(firstFrameworkMethod)
                            && allocated.contains("$$Lambda")) managementCallbacks++;
                    if ("prepareManagementWait".equals(firstFrameworkMethod)
                            && allocated.equals("java.time.Duration")) managementDurations++;
                    if ("finishRequestedIntentCloses".equals(firstFrameworkMethod)
                            && allocated.endsWith("$KeyIterator")) closeIterators++;
                }
            }
            System.out.printf(
                    "records=%d attempts=%d portObjects=%d resumeCallbacks=%d byteIterators=%d managementIterators=%d managementCallbacks=%d managementDurations=%d closeIterators=%d sourceTurns=%d%n",
                    records,
                    attempts,
                    portObjects,
                    resumeCallbacks,
                    byteIterators,
                    managementIterators,
                    managementCallbacks,
                    managementDurations,
                    closeIterators,
                    sourceTurns);
            assertTrue(
                    records >= REQUESTS,
                    "include all requests and any ordinary management records");
            System.out.printf(
                    "portOptionals=%d controlOptionals=%d%n", portOptionals, controlOptionals);
            assertEquals(REQUESTS, controlOptionals, "record every control Optional allocation");
            assertEquals(0, portOptionals, "a claimed record needs no additional presence wrapper");
            assertTrue(attempts >= records, "include no-data claims in the lane-call baseline");
            // A native record needs one Framework owner; each claim needs one lane invocation.
            // Object sizes, alignment, binding allocations and JDK container layouts are excluded.
            assertEquals(
                    attempts + records, portObjects, "no separate header-list owner per record");
            assertEquals(0, resumeCallbacks, "immediate permits need no resumption closure");
            assertEquals(0, sourceTurns, "the receive turn reads the source peer of its record");
            assertEquals(0, byteIterators, "byte accounting indexes the existing message list");
            assertEquals(0, managementIterators, "management lists need no cursor object");
            assertEquals(0, managementCallbacks, "timeout iteration needs no capturing callback");
            assertEquals(0, managementDurations, "an unchanged deadline needs no timer interval");
            assertEquals(
                    0, closeIterators, "peer close work needs a close request or route change");
        } finally {
            Files.deleteIfExists(recordingPath);
        }
    }

    private static void exercise(Path recordingPath) throws Exception {
        long now = System.nanoTime();
        try (var queue =
                        new ZLinkApplicationJobQueue(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(64),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0);
                var context = Zlink.createContext();
                var source =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "ingress-cost",
                                System::currentTimeMillis,
                                () -> now,
                                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT);
                var target =
                        new ZLinkJavaRawMeshNode(
                                context,
                                "ingress-cost",
                                System::currentTimeMillis,
                                () -> now,
                                ZLinkServiceLivenessRegistry.DEFAULT_PROBE_INTERVAL,
                                ZLinkServiceLivenessRegistry.DEFAULT_PEER_TIMEOUT)) {
            var sourceId = RoutingId.from("ingress-cost-source");
            var targetId = RoutingId.from("ingress-cost-target");
            String endpoint = "inproc://ingress-cost-target-" + UUID.randomUUID();
            target.setApplicationJobQueue(queue);
            target.setApplicationReceiver(
                    new ZLinkMeshApplicationReceiver() {
                        @Override
                        public void accept(ZLinkMeshDispatchRecord record) {
                            try (record;
                                    var reply = Message.from(new byte[PAYLOAD_BYTES])) {
                                record.reply(List.of(reply));
                            }
                        }

                        @Override
                        public CompletionStage<Integer> submitLocalNodeSend(
                                RoutingId sourceNodeRid,
                                MetadataFrame metadata,
                                List<Message> parts) {
                            throw new AssertionError("remote ingress fixture");
                        }
                    });
            source.setRoutingId(sourceId);
            target.setRoutingId(targetId);
            source.setBind("inproc://ingress-cost-source-" + UUID.randomUUID());
            target.setBind(endpoint);
            source.start();
            target.start();
            var ready = new CompletableFuture<Void>();
            try (var observer =
                    source.onPeerStateChanged(
                            targetId,
                            () -> {
                                if (source.observePeerRoute(targetId).ready()) ready.complete(null);
                            },
                            () -> {})) {
                source.connectPeer(endpoint, targetId);
                ready.get(5, TimeUnit.SECONDS);
            }
            requests(source, targetId, WARMUP);
            try (var recording = new Recording()) {
                recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
                recording.enable("jdk.DataLoss");
                recording.start();
                for (int index = 0; index < REQUESTS; index++) {
                    observedAllocation = Optional.of(sourceId);
                }
                requests(source, targetId, REQUESTS);
                recording.stop();
                recording.dump(recordingPath);
            }
        }
    }

    private static void requests(ZLinkJavaRawMeshNode source, RoutingId target, int count)
            throws Exception {
        for (int i = 0; i < count; i++) {
            try (var packet = Message.from("allocation.packet");
                    var body = Message.from(new byte[PAYLOAD_BYTES])) {
                try (var reply =
                        source.inSourceTurn(
                                        () ->
                                                source.requestNode(
                                                        target,
                                                        MetadataFrame.getDefaultInstance(),
                                                        List.of(packet, body),
                                                        REQUEST_TIMEOUT,
                                                        null,
                                                        null,
                                                        null))
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)) {
                    assertNotNull(reply);
                    assertEquals(PAYLOAD_BYTES, reply.parts().getFirst().size());
                }
            }
        }
    }
}
