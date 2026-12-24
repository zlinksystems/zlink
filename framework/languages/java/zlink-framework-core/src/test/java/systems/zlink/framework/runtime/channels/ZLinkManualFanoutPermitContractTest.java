package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Queue;
import java.util.concurrent.ConcurrentLinkedQueue;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Contract test verifying Classic fanout acquires UNPAUSABLE permits before subscribe, transfers
 * them to dispatch with payload bytes, stops at effective maximum, and resumes immediately when a
 * permit is released.
 */
final class ZLinkManualFanoutPermitContractTest {
    @Test
    void manualFanoutAcquiresUnpausablePermitAndStopsAtEffectiveLimit() throws Exception {
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService infra = Executors.newSingleThreadScheduledExecutor();
        Queue<ZLinkBackendTopicMessage> inbound = new ConcurrentLinkedQueue<>();
        AtomicInteger subscribeCalls = new AtomicInteger();
        CountDownLatch firstReceived = new CountDownLatch(1);
        CountDownLatch bothReceived = new CountDownLatch(2);
        List<ZLinkApplicationJobQueue.Permit> heldPermits =
                java.util.Collections.synchronizedList(new java.util.ArrayList<>());

        ZLinkBackendSubscriberSocket fakeSub =
                new ZLinkBackendSubscriberSocket() {
                    @Override
                    public String name() {
                        return "fake-sub";
                    }

                    @Override
                    public void setChannelName(String channelName) {}

                    @Override
                    public void setSubscription(String topic) {}

                    @Override
                    public void bind(String endpoint) {}

                    @Override
                    public void connect(String endpoint) {}

                    @Override
                    public void disconnect(String endpoint) {}

                    @Override
                    public boolean waitForReadable(Duration timeout) {
                        return !inbound.isEmpty();
                    }

                    @Override
                    public ZLinkBackendTopicMessage subscribe(ZLinkBackendRecvMode mode) {
                        subscribeCalls.incrementAndGet();
                        return inbound.poll();
                    }

                    @Override
                    public void close() {}
                };

        ZLinkChannelBackendAdapter fakeBackend =
                new ZLinkChannelBackendAdapter() {
                    @Override
                    public ZLinkBackendContext createContext() {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket
                            createDealerSocket(ZLinkBackendContext context) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket
                            createRouterSocket(ZLinkBackendContext context) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public systems.zlink.framework.runtime.internal.backend
                                    .ZLinkBackendPublisherSocket
                            createPublisherSocket(
                                    ZLinkBackendContext context, Duration sendTimeout) {
                        throw new UnsupportedOperationException();
                    }

                    @Override
                    public ZLinkBackendSubscriberSocket createSubscriberSocket(
                            ZLinkBackendContext context) {
                        return fakeSub;
                    }

                    @Override
                    public void bindListener(
                            String channelName,
                            String endpoint,
                            java.util.function.Consumer<String> bind) {
                        bind.accept(endpoint);
                    }
                };

        ZLinkBackendContext fakeContext =
                new ZLinkBackendContext() {
                    @Override
                    public String name() {
                        return "fake-ctx";
                    }

                    @Override
                    public void shutdown() {}

                    @Override
                    public void close() {}
                };

        try (var queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        80,
                        60,
                        1024L * 1024L)) {
            var runtime =
                    new ZLinkManualFanoutRuntime(
                            fakeBackend,
                            null,
                            fakeContext,
                            scheduler,
                            infra,
                            (ch, msg) -> {
                                var ownership = ZLinkApplicationJobContext.transferToQueuedJob();
                                if (ownership != null) {
                                    // Keep the permit queued to simulate a slow consumer.
                                    heldPermits.add(
                                            ZLinkApplicationJobContext.current().orElseThrow());
                                }
                                msg.parts().forEach(Message::close);
                                firstReceived.countDown();
                                bothReceived.countDown();
                            },
                            Map.of("ch", List.of("events")),
                            () -> {},
                            queue);
            try {
                runtime.start();
                runtime.connections("ch").connect("inproc://fanout-permit-test");
                inbound.add(
                        new ZLinkBackendTopicMessage(
                                Optional.of(RoutingId.from("pub-1")),
                                "ch",
                                "events",
                                zlink.framework.service.v1.ServiceWireV1.MetadataFrame
                                        .getDefaultInstance(),
                                List.of(Message.from("payload-1"))));
                inbound.add(
                        new ZLinkBackendTopicMessage(
                                Optional.of(RoutingId.from("pub-1")),
                                "ch",
                                "events",
                                zlink.framework.service.v1.ServiceWireV1.MetadataFrame
                                        .getDefaultInstance(),
                                List.of(Message.from("payload-2"))));

                assertTrue(firstReceived.await(5, TimeUnit.SECONDS));
                // First message transferred its UNPAUSABLE permit; effective limit is 1.
                assertEquals(1L, queue.queuedApplicationJobs());
                assertEquals(1L, queue.unpausableInUse());
                assertEquals(
                        4096L + 2L * ("events".length() + "payload-1".length()),
                        queue.jobMemoryBytes());
                // Second message must NOT be subscribed while unpausableInUse == M.
                assertNull(queue.reserveAvailable(ZLinkApplicationJobQueue.Origin.UNPAUSABLE));
                assertEquals(1, subscribeCalls.get());
                assertEquals(1, inbound.size());

                // Returning the permit resumes the waiting receive, which takes the second message.
                heldPermits.remove(0).close();
                assertTrue(bothReceived.await(5, TimeUnit.SECONDS));
                assertEquals(2, subscribeCalls.get());
                assertEquals(1L, queue.queuedApplicationJobs());

                // Returning the last permit releases capacity cleanly.
                heldPermits.remove(0).close();
                assertEquals(0L, queue.queuedApplicationJobs());
                assertEquals(0L, queue.jobMemoryBytes());
            } finally {
                runtime.close();
            }
        } finally {
            scheduler.shutdownNow();
            infra.shutdownNow();
        }
    }
}
