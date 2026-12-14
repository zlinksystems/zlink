package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.*;

import com.sun.management.ThreadMXBean;

import jdk.jfr.Recording;
import jdk.jfr.consumer.RecordingFile;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.service.ZLinkRouteMeshApplicationWire;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.testsupport.ChildJvm;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.lang.management.ManagementFactory;
import java.nio.file.Files;
import java.nio.file.Path;
import java.util.Collection;
import java.util.List;
import java.util.OptionalLong;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;

/** Measures the owned service-frame representation through a connected raw mesh send. */
public final class ZLinkSendFrameContainerAllocationTest {
    private static final int SAMPLES = 100;
    private static final byte[] PAYLOAD = new byte[1024];
    private static volatile List<Message> baselineFrames;

    @Test
    void sendOwnsOnlyItsFinalImmutableFrameList() throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    public static void main(String[] args) throws Exception {
        if (args.length == 2 && args[0].equals("--benchmark")) {
            systems.zlink.framework.runtime.internal.service.ZLinkServiceSendHeaderAllocationTest
                    .benchmarkPaths(
                            Path.of(args[1]),
                            ZLinkSendFrameContainerAllocationTest.class,
                            List.of("2", "3"),
                            2_000);
            return;
        }
        long excessObjects = 0;
        long excessBytes = 0;
        for (boolean metadata : new boolean[] {false, true}) {
            try (Fixture fixture = new Fixture()) {
                fixture.sendBatch(200, metadata);
                long[] baseline =
                        recordContainers(
                                ZLinkSendFrameContainerAllocationTest::baselineBatch, true);
                long[] actual = recordContainers(() -> fixture.sendBatch(SAMPLES, metadata), false);
                System.out.printf(
                        "metadata=%s baselineObjects=%d actualObjects=%d baselineBytes=%d actualBytes=%d sends=%d%n",
                        metadata, baseline[0], actual[0], baseline[1], actual[1], SAMPLES);
                assertTrue(baseline[0] > 0, "the ordinary immutable list is the positive control");
                excessObjects += Math.abs(actual[0] - baseline[0]);
                excessBytes += Math.abs(actual[1] - baseline[1]);
            }
        }
        assertEquals(
                0,
                excessObjects,
                "no mutable or copied frame container beyond the immutable baseline");
        assertEquals(
                0, excessBytes, "no frame-container bytes beyond the same-JVM immutable baseline");
    }

    private static void baselineBatch() {
        try (Message header = Message.from("header");
                Message body = Message.from("body")) {
            for (int index = 0; index < SAMPLES; index++) {
                baselineList(header, body);
            }
        }
    }

    private static void baselineList(Message header, Message body) {
        baselineFrames = List.copyOf(List.of(header, body));
    }

    @FunctionalInterface
    interface Action {
        void run() throws Exception;
    }

    private static long[] recordContainers(Action action, boolean baseline) throws Exception {
        Path file = Files.createTempFile("zlink-frame-containers-", ".jfr");
        try {
            try (Recording recording = new Recording()) {
                recording.enable("jdk.ObjectAllocationOutsideTLAB").withStackTrace();
                recording.enable("jdk.DataLoss");
                recording.start();
                action.run();
                recording.stop();
                recording.dump(file);
            }
            long objects = 0;
            long bytes = 0;
            try (var events = new RecordingFile(file)) {
                while (events.hasMoreEvents()) {
                    var event = events.readEvent();
                    assertNotEquals("jdk.DataLoss", event.getEventType().getName());
                    if (!event.getEventType().getName().equals("jdk.ObjectAllocationOutsideTLAB"))
                        continue;
                    String className = event.getClass("objectClass").getName();
                    if ((!className.startsWith("java.util.") && !className.startsWith("["))
                            || className.contains("$$Lambda")) continue;
                    Class<?> type = Class.forName(className);
                    boolean container =
                            Collection.class.isAssignableFrom(type)
                                    || (type.isArray() && !type.getComponentType().isPrimitive());
                    if (!container || event.getStackTrace() == null) continue;
                    String owner = null;
                    String method = null;
                    for (var frame : event.getStackTrace().getFrames()) {
                        String candidate = frame.getMethod().getType().getName();
                        if (candidate.startsWith("systems.zlink.framework.")) {
                            owner = candidate;
                            method = frame.getMethod().getName();
                            break;
                        }
                    }
                    boolean included =
                            baseline
                                    ? ZLinkSendFrameContainerAllocationTest.class
                                                    .getName()
                                                    .equals(owner)
                                            && "baselineList".equals(method)
                                    : (ZLinkRouteMeshApplicationWire.class.getName().equals(owner)
                                                    && "messages".equals(method))
                                            || (ZLinkJavaRawServicePort.class
                                                            .getName()
                                                            .equals(owner)
                                                    && "claimMessages".equals(method));
                    if (included) {
                        objects++;
                        bytes += event.getLong("allocationSize");
                    }
                }
            }
            return new long[] {objects, bytes};
        } finally {
            Files.deleteIfExists(file);
        }
    }

    /**
     * Same benchmark signature as the admission fixture, called only through its public surface.
     */
    public static long[] measureSendPath(String arity, int count) throws Exception {
        ThreadMXBean allocations = (ThreadMXBean) ManagementFactory.getThreadMXBean();
        try (Fixture fixture = new Fixture()) {
            long before = allocations.getCurrentThreadAllocatedBytes();
            long cpuStart = allocations.getCurrentThreadCpuTime();
            long start = System.nanoTime();
            fixture.sendBatch(count, arity.equals("3"));
            return new long[] {
                System.nanoTime() - start,
                allocations.getCurrentThreadAllocatedBytes() - before,
                allocations.getCurrentThreadCpuTime() - cpuStart
            };
        }
    }

    static final class Fixture implements AutoCloseable {
        final systems.zlink.contracts.core.Context context = Zlink.createContext();
        final ZLinkApplicationJobQueue queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.empty(),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null));
        final ZLinkJavaRawMeshNode source = new ZLinkJavaRawMeshNode(context, "send-frames");
        final ZLinkJavaRawMeshNode target = new ZLinkJavaRawMeshNode(context, "send-frames");
        final RoutingId targetId = RoutingId.from("send-frames-target");
        final AtomicReference<Throwable> receiveFailure = new AtomicReference<>();
        final MetadataFrame metadata =
                ZLinkApplicationMetadata.empty().with("trace", "value").frame();
        volatile CountDownLatch deliveries;
        volatile java.util.Map<String, String> expectedMetadata = java.util.Map.of();

        Fixture() throws Exception {
            this(null);
        }

        Fixture(String channel) throws Exception {
            try {
                String endpoint = "inproc://send-frames-" + UUID.randomUUID();
                source.setRoutingId(RoutingId.from("send-frames-source"));
                source.setBind(endpoint + "-source");
                target.setRoutingId(targetId);
                target.setBind(endpoint);
                if (channel != null) target.addChannel(channel);
                target.setApplicationJobQueue(queue);
                target.startDispatch(
                        record -> {
                            try (record) {
                                assertArrayEquals(PAYLOAD, record.parts().getFirst().toByteArray());
                                assertEquals(
                                        expectedMetadata,
                                        ZLinkApplicationMetadata.values(
                                                record.applicationMetadata()));
                            } catch (Throwable failure) {
                                receiveFailure.compareAndSet(null, failure);
                            } finally {
                                deliveries.countDown();
                            }
                        });
                source.start();
                target.start();
                var ready = new CompletableFuture<Void>();
                try (var observation =
                        source.onStateChanged(
                                () -> {
                                    if (source.readyPeerCount() > 0) ready.complete(null);
                                })) {
                    source.connectPeer(endpoint, targetId);
                    ready.get(10, TimeUnit.SECONDS);
                }
            } catch (Exception | Error failure) {
                try {
                    close();
                } catch (RuntimeException | Error cleanupFailure) {
                    failure.addSuppressed(cleanupFailure);
                }
                throw failure;
            }
        }

        void sendBatch(int count, boolean included) throws Exception {
            expectedMetadata = included ? java.util.Map.of("trace", "value") : java.util.Map.of();
            deliveries = new CountDownLatch(count);
            for (int index = 0; index < count; index++) {
                try (Message payload = Message.from(PAYLOAD)) {
                    source.spotNode()
                            .sendToNode(
                                    targetId,
                                    included ? metadata : MetadataFrame.getDefaultInstance(),
                                    List.of(payload))
                            .toCompletableFuture()
                            .join();
                }
            }
            assertTrue(deliveries.await(10, TimeUnit.SECONDS), "all sends must be delivered");
            assertNull(receiveFailure.get(), "received payload remains unchanged");
        }

        @Override
        public void close() {
            try (context;
                    queue;
                    target;
                    source) {
                // Close every owner even if an earlier resource reports failure.
            }
        }
    }
}
