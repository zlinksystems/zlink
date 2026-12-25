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
import systems.zlink.framework.runtime.internal.service.ZLinkServiceNodeDescriptor;
import systems.zlink.framework.testing.ZLinkLocationStoreTestAdapter;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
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
    private static final int PUBLISHERS = 2;
    private static final int QUEUED_PER_PUBLISHER = 4;
    private static final Duration BEACON_INTERVAL = Duration.ofMillis(300);
    // Long enough for a slow computer to register the wait for a permit before it ends.
    private static final Duration PUBLISHER_TIMEOUT = Duration.ofSeconds(1);
    private static final Duration PAST_THE_TIMEOUT = Duration.ofMillis(1800);

    @Test
    void locationRuntimeKeepsEveryPublisherPastItsDeadlineWhilePaused() throws Exception {
        keepsEveryPublisherPastItsDeadlineWhilePaused(
                ZLinkFanoutLivenessPauseRealSocketTest::startLocationRuntime);
    }

    @Test
    void manualRuntimeKeepsEveryPublisherPastItsDeadlineWhilePaused() throws Exception {
        keepsEveryPublisherPastItsDeadlineWhilePaused(
                ZLinkFanoutLivenessPauseRealSocketTest::startManualRuntime);
    }

    @Test
    void locationRuntimeRemovesAClosedPublisherByItsEventWhilePaused() throws Exception {
        removesAClosedPublisherByItsEventWhilePaused(
                ZLinkFanoutLivenessPauseRealSocketTest::startLocationRuntime);
    }

    @Test
    void manualRuntimeRemovesAClosedPublisherByItsEventWhilePaused() throws Exception {
        removesAClosedPublisherByItsEventWhilePaused(
                ZLinkFanoutLivenessPauseRealSocketTest::startManualRuntime);
    }

    @Test
    void locationRuntimeExpiresASilentPublisherAfterThePause() throws Exception {
        expiresASilentPublisherAfterThePause(
                ZLinkFanoutLivenessPauseRealSocketTest::startLocationRuntime);
    }

    @Test
    void manualRuntimeExpiresASilentPublisherAfterThePause() throws Exception {
        expiresASilentPublisherAfterThePause(
                ZLinkFanoutLivenessPauseRealSocketTest::startManualRuntime);
    }

    private static void expiresASilentPublisherAfterThePause(Start start) throws Exception {
        try (var fixture = new Fixture(start, BEACON_INTERVAL, PUBLISHER_TIMEOUT)) {
            // Every record is read before the pause, so the sockets are empty when it ends.
            Thread.sleep(50);
            var held = fixture.holdTheOnlyPermit();
            try {
                Thread.sleep(PAST_THE_TIMEOUT.toMillis());
                assertEquals(PUBLISHERS, fixture.subscribersCreated.get());
                assertEquals(PUBLISHERS, fixture.subscriber.readyPublishers());
            } finally {
                held.close();
            }
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (fixture.subscribersCreated.get() < 2 * PUBLISHERS) {
                assertTrue(
                        System.nanoTime() < until,
                        "a silent publisher must expire once its remaining time is read out");
                Thread.sleep(10);
            }
        }
    }

    private static void keepsEveryPublisherPastItsDeadlineWhilePaused(Start start)
            throws Exception {
        try (var fixture = new Fixture(start, BEACON_INTERVAL, PUBLISHER_TIMEOUT)) {
            var held = fixture.holdTheOnlyPermit();
            try {
                for (int publisher = 0; publisher < PUBLISHERS; publisher++) {
                    for (int i = 0; i < QUEUED_PER_PUBLISHER; i++) {
                        fixture.publish(publisher, "queued-" + publisher + "-" + i);
                    }
                }
                // Both publishers keep sending past their deadline. Nothing is read.
                long until = System.nanoTime() + PAST_THE_TIMEOUT.toNanos();
                while (System.nanoTime() < until) {
                    fixture.publishWarmups();
                    Thread.sleep(50);
                }
                assertEquals(
                        PUBLISHERS,
                        fixture.subscribersCreated.get(),
                        "a SUB socket must not be replaced while it waits for a permit");
                assertEquals(PUBLISHERS, fixture.subscriber.readyPublishers());
                assertEquals(0, fixture.seen.size());
            } finally {
                held.close();
            }

            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (!fixture.allQueued.await(20, TimeUnit.MILLISECONDS)) {
                assertTrue(
                        System.nanoTime() < until,
                        "every queued fanout record must arrive once reading resumes");
                fixture.publishWarmups();
            }
            assertEquals(PUBLISHERS * QUEUED_PER_PUBLISHER, fixture.seen.size());
            assertEquals(0, fixture.duplicates.get());
            assertEquals(PUBLISHERS, fixture.subscribersCreated.get());
        }
    }

    private static void removesAClosedPublisherByItsEventWhilePaused(Start start) throws Exception {
        // The 15s deadline cannot remove the publisher within this test.
        try (var fixture = new Fixture(start, Duration.ofSeconds(5), Duration.ofSeconds(15))) {
            var held = fixture.holdTheOnlyPermit();
            try {
                fixture.publish(1, "queued-1-0");
                fixture.publishers.get(1).close();
                long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
                while (fixture.subscriber.readyPublishers() != 1) {
                    assertTrue(
                            System.nanoTime() < until,
                            "the disconnect event must remove the publisher while paused");
                    Thread.sleep(10);
                }
            } finally {
                held.close();
            }
        }
    }

    /** One runtime under test, reading every endpoint into the fixture. */
    private interface Subscriber extends AutoCloseable {
        int readyPublishers();

        @Override
        void close();
    }

    private interface Start {
        Subscriber start(Fixture fixture) throws Exception;
    }

    private static final class Fixture implements AutoCloseable {
        private final Duration beaconInterval;
        private final Duration publisherTimeout;
        private final Set<String> seen = ConcurrentHashMap.newKeySet();
        private final Set<String> warm = ConcurrentHashMap.newKeySet();
        private final AtomicInteger duplicates = new AtomicInteger();
        private final CountDownLatch allQueued =
                new CountDownLatch(PUBLISHERS * QUEUED_PER_PUBLISHER);
        private final AtomicInteger subscribersCreated = new AtomicInteger();
        private final ZLinkJavaBackendAdapterFactory factory = new ZLinkJavaBackendAdapterFactory();
        private final ZLinkChannelBackendAdapter backend =
                countingBackend(factory.createChannelAdapter(null), subscribersCreated);
        private final ScheduledExecutorService scheduler =
                Executors.newSingleThreadScheduledExecutor();
        private final ScheduledExecutorService infrastructure =
                Executors.newSingleThreadScheduledExecutor();
        private final ZLinkApplicationJobQueue queue =
                ZLinkApplicationJobQueueTesting.withMemoryLimit(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(1),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null),
                        100,
                        0,
                        1024L * 1024L);
        private final ZLinkBackendContext context = backend.createContext();
        private final List<String> endpoints = new ArrayList<>();
        private final List<ZLinkBackendPublisherSocket> publishers = new ArrayList<>();
        private final Subscriber subscriber;

        private Fixture(Start start, Duration beaconInterval, Duration publisherTimeout)
                throws Exception {
            this.beaconInterval = beaconInterval;
            this.publisherTimeout = publisherTimeout;
            for (int i = 0; i < PUBLISHERS; i++) {
                var publisher = backend.createPublisherSocket(context, Duration.ofSeconds(2));
                publisher.bind("tcp://127.0.0.1:0");
                endpoints.add(publisher.lastEndpoint());
                publishers.add(publisher);
            }
            subscriber = start.start(this);
            long until = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
            while (warm.size() < PUBLISHERS || subscriber.readyPublishers() < PUBLISHERS) {
                assertTrue(System.nanoTime() < until, "fanout warmup timed out");
                publishWarmups();
                Thread.sleep(20);
            }
            assertEquals(PUBLISHERS, subscribersCreated.get());
        }

        private ZLinkApplicationJobQueue.Permit holdTheOnlyPermit() throws Exception {
            return queue.acquire(ZLinkApplicationJobQueue.Origin.UNPAUSABLE)
                    .toCompletableFuture()
                    .get(5, TimeUnit.SECONDS);
        }

        private void publishWarmups() {
            for (int i = 0; i < PUBLISHERS; i++) publish(i, "warmup-" + i);
        }

        private void publish(int publisher, String payload) {
            try (var message = Message.from(payload.getBytes(StandardCharsets.UTF_8))) {
                publishers.get(publisher).publish("topic", List.of(message), SendFlags.NONE);
            }
        }

        private void dispatch(String channel, ZLinkBackendTopicMessage message) {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            try {
                String body = message.parts().getFirst().toUtf8String();
                if (body.startsWith("warmup")) {
                    warm.add(body);
                } else {
                    if (!seen.add(body)) duplicates.incrementAndGet();
                    allQueued.countDown();
                }
            } finally {
                message.parts().forEach(Message::close);
            }
        }

        @Override
        public void close() {
            try {
                subscriber.close();
                publishers.forEach(ZLinkBackendPublisherSocket::close);
                queue.close();
                context.close();
            } finally {
                scheduler.shutdownNow();
                infrastructure.shutdownNow();
            }
        }
    }

    private static Subscriber startLocationRuntime(Fixture fixture) throws Exception {
        List<ZLinkFanoutPublisherDescriptor> rows = new ArrayList<>();
        for (int i = 0; i < PUBLISHERS; i++) {
            rows.add(
                    new ZLinkFanoutPublisherDescriptor(
                            "events",
                            RoutingId.from("publisher-" + i),
                            1,
                            1,
                            fixture.endpoints.get(i),
                            ZLinkFrameworkRuntimeState.SERVING,
                            ZLinkServiceNodeDescriptor.PLAINTEXT_SECURITY_IDENTITY,
                            "owner",
                            1,
                            Instant.now()));
        }
        ZLinkLocationRepository store =
                new ZLinkLocationStoreTestAdapter() {
                    @Override
                    public CompletionStage<ZLinkLocationPage<ZLinkFanoutPublisherDescriptor>>
                            listFanoutPublishers(String channelName, ZLinkPageRequest page) {
                        return CompletableFuture.completedFuture(
                                new ZLinkLocationPage<>(rows, null));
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
        var runtime =
                new ZLinkFanoutLocationRuntime(
                        store,
                        () -> new ZLinkLocationOwnerToken("owner", 1),
                        fixture.backend,
                        fixture.factory.createMonitoringAdapter(null),
                        fixture.context,
                        new ZLinkChannelSocketRegistry(),
                        fixture.scheduler,
                        fixture.infrastructure,
                        Duration.ofMillis(10),
                        100,
                        fixture::dispatch,
                        Map.of("events", List.of("topic")),
                        fixture.queue,
                        fixture.beaconInterval,
                        fixture.publisherTimeout);
        runtime.start(
                        List.of(
                                new ZLinkChannelRuntime.AutoConnectSurface(
                                        ZLinkAutoConnectType.FANOUT,
                                        "events",
                                        ZLinkLocationRole.SUB,
                                        RoutingId.from("subscriber"),
                                        "",
                                        100,
                                        null,
                                        List.of())))
                .toCompletableFuture()
                .get(5, TimeUnit.SECONDS);
        return new Subscriber() {
            @Override
            public int readyPublishers() {
                return (int)
                        runtime.publisherSnapshots("events").stream()
                                .filter(publisher -> publisher.ready())
                                .count();
            }

            @Override
            public void close() {
                runtime.close();
            }
        };
    }

    private static Subscriber startManualRuntime(Fixture fixture) {
        var runtime =
                new ZLinkManualFanoutRuntime(
                        fixture.backend,
                        fixture.factory.createMonitoringAdapter(null),
                        fixture.context,
                        fixture.scheduler,
                        fixture.infrastructure,
                        fixture::dispatch,
                        Map.of("events", List.of("topic")),
                        () -> {},
                        fixture.queue,
                        fixture.beaconInterval,
                        fixture.publisherTimeout);
        runtime.start();
        fixture.endpoints.forEach(endpoint -> runtime.connections("events").connect(endpoint));
        return new Subscriber() {
            @Override
            public int readyPublishers() {
                return (int)
                        runtime.publisherSnapshots("events").stream()
                                .filter(publisher -> publisher.ready())
                                .count();
            }

            @Override
            public void close() {
                runtime.close();
            }
        };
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
            public ZLinkBackendSubscriberSocket createSubscriberSocket(
                    ZLinkBackendContext context) {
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
