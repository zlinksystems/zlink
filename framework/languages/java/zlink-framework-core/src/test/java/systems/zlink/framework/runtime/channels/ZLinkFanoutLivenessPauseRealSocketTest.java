package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.locations.ZLinkLocationPage;
import systems.zlink.framework.locations.ZLinkLocationRole;
import systems.zlink.framework.locations.ZLinkPageRequest;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeState;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueueTesting;
import systems.zlink.framework.runtime.internal.locations.ZLinkAutoConnectType;
import systems.zlink.framework.runtime.internal.locations.ZLinkFanoutPublisherDescriptor;
import systems.zlink.framework.runtime.internal.locations.ZLinkFanoutPublisherDescriptorKey;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationOwnerToken;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteIntent;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteResult;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationWriteStatus;
import systems.zlink.framework.runtime.internal.service.ZLinkClassicFanoutLiveness;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executors;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.Consumer;

final class ZLinkFanoutLivenessPauseRealSocketTest {
    private static final Duration BEACON_INTERVAL = Duration.ofMillis(100);
    private static final Duration PUBLISHER_TIMEOUT = Duration.ofMillis(300);

    @Test
    void fanoutLocationRuntimeKeepsSubSocketAlivePastDeadlineWhilePaused() throws Exception {
        String endpoint = "inproc://fanout-loc-pause-" + UUID.randomUUID();
        var factory = new ZLinkJavaBackendAdapterFactory();
        var realBackend = factory.createChannelAdapter(null);
        var monitoring = factory.createMonitoringAdapter(null);
        var subCreated = new AtomicInteger();
        var backend = countingBackend(realBackend, subCreated);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService infra = Executors.newSingleThreadScheduledExecutor();
        Set<String> seen = ConcurrentHashMap.newKeySet();
        var duplicates = new AtomicInteger();
        var readyReceived = new CountDownLatch(1);
        int queuedCount = 4;
        var allQueued = new CountDownLatch(queuedCount);

        var row =
                new ZLinkFanoutPublisherDescriptor(
                        "events",
                        RoutingId.from("pub-loc"),
                        1,
                        1,
                        endpoint,
                        ZLinkFrameworkRuntimeState.SERVING,
                        ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                        "owner",
                        1,
                        Instant.now());
        ZLinkLocationRepository store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>>
                            listFanoutPublishers(String channelName, ZLinkPageRequest page) {
                        return CompletableFuture.completedFuture(
                                new ZLinkLocationPage<>(List.of(row), null));
                    }

                    @Override
                    public CompletionStage<ZLinkLocationWriteResult> updateFanoutPublisher(
                            ZLinkFanoutPublisherDescriptor descriptor,
                            ZLinkLocationWriteIntent intent) {
                        return CompletableFuture.completedFuture(
                                ZLinkLocationWriteResult.stored(1, Instant.now()));
                    }

                    @Override
                    public CompletionStage<ZLinkLocationWriteStatus> removeFanoutPublisher(
                            ZLinkFanoutPublisherDescriptorKey key, ZLinkLocationOwnerToken owner) {
                        return CompletableFuture.completedFuture(ZLinkLocationWriteStatus.STORED);
                    }
                };

        try (var context = backend.createContext();
                var pub = backend.createPublisherSocket(context, Duration.ofSeconds(2));
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                1024L * 1024L);
                var runtime =
                        new ZLinkFanoutLocationRuntime(
                                store,
                                () -> new ZLinkLocationOwnerToken("owner", 1),
                                backend,
                                monitoring,
                                context,
                                new ZLinkChannelSocketRegistry(),
                                scheduler,
                                infra,
                                Duration.ofMillis(10),
                                100,
                                (channel, msg) -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    try {
                                        String body = msg.parts().getFirst().toUtf8String();
                                        if ("warmup".equals(body)) {
                                            readyReceived.countDown();
                                        } else {
                                            if (!seen.add(body)) {
                                                duplicates.incrementAndGet();
                                            }
                                            allQueued.countDown();
                                        }
                                    } finally {
                                        msg.parts().forEach(Message::close);
                                    }
                                },
                                Map.of("events", List.of("topic")),
                                queue,
                                BEACON_INTERVAL,
                                PUBLISHER_TIMEOUT)) {
            pub.bind(endpoint);
            runtime.start(
                            List.of(
                                    new ZLinkChannelRuntime.AutoConnectSurface(
                                            ZLinkAutoConnectType.FANOUT,
                                            "events",
                                            ZLinkLocationRole.SUB,
                                            RoutingId.from("sub-loc"),
                                            "",
                                            100,
                                            null,
                                            List.of())))
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);

            // Publish until subscriber connects and receives warmup.
            long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!readyReceived.await(20, TimeUnit.MILLISECONDS)) {
                assertTrue(System.nanoTime() < connectDeadline, "fanout warmup timed out");
                publish(pub, "topic", "warmup");
            }
            assertEquals(1, subCreated.get());

            // Exhaust the single unpausable permit past the 300ms publisher timeout.
            var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                            .toCompletableFuture()
                            .join();
            try {
                for (int i = 0; i < queuedCount; i++) {
                    publish(pub, "topic", "queued-" + i);
                }
                Thread.sleep(500);
                assertEquals(
                        1,
                        subCreated.get(),
                        "SUB socket must not be replaced while paused on permit wait");
                assertTrue(runtime.publisherSnapshots("events").getFirst().ready());
                assertEquals(0, seen.size());
            } finally {
                held.close();
            }

            assertTrue(
                    allQueued.await(5, TimeUnit.SECONDS),
                    "all queued fanout records must be delivered once reading resumes");
            assertEquals(queuedCount, seen.size());
            assertEquals(0, duplicates.get());
            assertEquals(1, subCreated.get());
        } finally {
            scheduler.shutdownNow();
            infra.shutdownNow();
        }
    }

    @Test
    void manualFanoutRuntimeKeepsSubSocketAlivePastDeadlineWhilePaused() throws Exception {
        String endpoint = "inproc://fanout-man-pause-" + UUID.randomUUID();
        var factory = new ZLinkJavaBackendAdapterFactory();
        var realBackend = factory.createChannelAdapter(null);
        var monitoring = factory.createMonitoringAdapter(null);
        var subCreated = new AtomicInteger();
        var backend = countingBackend(realBackend, subCreated);
        ScheduledExecutorService scheduler = Executors.newSingleThreadScheduledExecutor();
        ScheduledExecutorService infra = Executors.newSingleThreadScheduledExecutor();
        Set<String> seen = ConcurrentHashMap.newKeySet();
        var duplicates = new AtomicInteger();
        var readyReceived = new CountDownLatch(1);
        int queuedCount = 4;
        var allQueued = new CountDownLatch(queuedCount);

        try (var context = backend.createContext();
                var pub = backend.createPublisherSocket(context, Duration.ofSeconds(2));
                var queue =
                        ZLinkApplicationJobQueueTesting.withMemoryLimit(
                                ZLinkApplicationJobQueueProfile.BALANCED,
                                OptionalLong.of(1),
                                new ZLinkApplicationJobQueue.ProcessorCandidates(
                                        1, null, null, null),
                                100,
                                0,
                                1024L * 1024L);
                var runtime =
                        new ZLinkManualFanoutRuntime(
                                backend,
                                monitoring,
                                context,
                                scheduler,
                                infra,
                                (channel, msg) -> {
                                    ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                                    try {
                                        String body = msg.parts().getFirst().toUtf8String();
                                        if ("warmup".equals(body)) {
                                            readyReceived.countDown();
                                        } else {
                                            if (!seen.add(body)) {
                                                duplicates.incrementAndGet();
                                            }
                                            allQueued.countDown();
                                        }
                                    } finally {
                                        msg.parts().forEach(Message::close);
                                    }
                                },
                                Map.of("events", List.of("topic")),
                                () -> {},
                                queue,
                                BEACON_INTERVAL,
                                PUBLISHER_TIMEOUT)) {
            pub.bind(endpoint);
            runtime.start();
            runtime.connections("events").connect(endpoint);

            long connectDeadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!readyReceived.await(20, TimeUnit.MILLISECONDS)) {
                assertTrue(System.nanoTime() < connectDeadline, "manual fanout warmup timed out");
                publish(pub, "topic", "warmup");
            }
            assertEquals(1, subCreated.get());

            var held =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                            .toCompletableFuture()
                            .join();
            try {
                for (int i = 0; i < queuedCount; i++) {
                    publish(pub, "topic", "queued-" + i);
                }
                Thread.sleep(500);
                assertEquals(
                        1,
                        subCreated.get(),
                        "manual SUB socket must not be replaced while paused on permit wait");
                assertTrue(runtime.publisherSnapshots("events").getFirst().ready());
                assertEquals(0, seen.size());
            } finally {
                held.close();
            }

            assertTrue(
                    allQueued.await(5, TimeUnit.SECONDS),
                    "all queued manual fanout records must be delivered once reading resumes");
            assertEquals(queuedCount, seen.size());
            assertEquals(0, duplicates.get());
            assertEquals(1, subCreated.get());
        } finally {
            scheduler.shutdownNow();
            infra.shutdownNow();
        }
    }

    private static void publish(ZLinkBackendPublisherSocket pub, String topic, String payload) {
        try (var msg = Message.from(payload.getBytes(StandardCharsets.UTF_8))) {
            pub.publish(topic, List.of(msg), SendFlags.NONE);
        }
    }

    private static ZLinkChannelBackendAdapter countingBackend(
            ZLinkChannelBackendAdapter delegate, AtomicInteger subCreated) {
        return new ZLinkChannelBackendAdapter() {
            @Override
            public ZLinkBackendContext createContext() {
                return delegate.createContext();
            }

            @Override
            public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
                return delegate.createDealerSocket(context);
            }

            @Override
            public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
                return delegate.createRouterSocket(context);
            }

            @Override
            public ZLinkBackendPublisherSocket createPublisherSocket(
                    ZLinkBackendContext context, Duration sendTimeout) {
                return delegate.createPublisherSocket(context, sendTimeout);
            }

            @Override
            public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
                subCreated.incrementAndGet();
                return delegate.createSubscriberSocket(context);
            }

            @Override
            public void bindListener(String channelName, String endpoint, Consumer<String> bind) {
                delegate.bindListener(channelName, endpoint, bind);
            }
        };
    }
}
