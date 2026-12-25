package systems.zlink.framework.runtime.binding;

import static org.junit.jupiter.api.Assertions.assertArrayEquals;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertNull;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.TopicMessage;
import systems.zlink.contracts.sockets.PubSocket;
import systems.zlink.contracts.sockets.RecvFlags;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.contracts.sockets.SubSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.configuration.FanoutChannelBuilder;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;

final class ZLinkFanoutNoDropTest {
    private static final String CHANNEL = "events";
    private static final String TOPIC = "topic";
    private static final long HWM_BYTES = 4_096L;
    private static final Duration SEND_TIMEOUT = Duration.ofSeconds(10);
    private static final Duration DEADLINE_TIMEOUT = Duration.ofMillis(500);
    private static final Duration RECEIVE_TIMEOUT = Duration.ofSeconds(3);
    private static final int MAX_FILL_ATTEMPTS = 256;
    private static final int STABLE_BACKPRESSURE_ATTEMPTS = 50;

    @Test
    void a_defaultNoDropLetsFastSubscriberReceiveAfterSlowSubscriberFills() throws Exception {
        try (Scenario scenario = Scenario.start(false, false, SEND_TIMEOUT)) {
            int published = 128;
            for (int index = 0; index < published; index++) {
                scenario.publish(payload(index));
                assertNotNull(receive(scenario.fast, RECEIVE_TIMEOUT));
            }

            int slowReceived = drainCount(scenario.slow);
            assertTrue(slowReceived > 0, "the slow subscriber never received a record");
            assertTrue(
                    slowReceived < published, "the slow subscriber did not exceed its receive HWM");
        }
    }

    @Test
    void b_noDropWaitsWithoutPartialDeliveryThenAllSubscribersReceive() throws Exception {
        try (Scenario scenario = Scenario.start(true, true, SEND_TIMEOUT);
                ExecutorService publisher = Executors.newSingleThreadExecutor()) {
            fillToBackpressure(scenario);
            byte[] expected =
                    new ZLinkJsonMessageSerializer().serialize(payload(MAX_FILL_ATTEMPTS)).bytes();
            CountDownLatch publishEntered = new CountDownLatch(1);
            CompletableFuture<Void> completion =
                    CompletableFuture.runAsync(
                            () -> {
                                publishEntered.countDown();
                                scenario.publish(payload(MAX_FILL_ATTEMPTS));
                            },
                            publisher);
            assertTrue(publishEntered.await(1, TimeUnit.SECONDS));

            assertNull(
                    receiveNow(scenario.fast),
                    "the blocked record was partially delivered to the ready subscriber");
            assertArrayEquals(expected, receiveMatching(scenario.slow, expected, RECEIVE_TIMEOUT));
            completion.get(5, TimeUnit.SECONDS);
            assertArrayEquals(expected, receive(scenario.fast, RECEIVE_TIMEOUT));
        }
    }

    @Test
    void c_noDropMapsSendTimeoutToDeadlineExceeded() throws Exception {
        try (Scenario scenario = Scenario.start(true, true, DEADLINE_TIMEOUT)) {
            fillToBackpressure(scenario);

            CompletionException failure =
                    assertThrows(
                            CompletionException.class,
                            () -> scenario.publish(payload(MAX_FILL_ATTEMPTS)));
            ZLinkFrameworkException frameworkFailure =
                    org.junit.jupiter.api.Assertions.assertInstanceOf(
                            ZLinkFrameworkException.class, unwrap(failure));
            assertEquals(ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED, frameworkFailure.kind());
            assertNull(receiveNow(scenario.fast));
        }
    }

    @Test
    void anEventLargerThanTheReceiveHwmArrivesAfterAnUnreadOne() throws Exception {
        try (Scenario scenario = Scenario.start(true, true, SEND_TIMEOUT, "tcp://127.0.0.1:0")) {
            String unread = payload(0);
            String large = "large-" + "x".repeat(24 * (int) HWM_BYTES);
            String last = payload(1);

            // No warm-up event follows this one, so the next readable event is the unread one.
            scenario.publish("ready");
            assertReceives(scenario.fast, "ready");
            assertReceives(scenario.slow, "ready");
            scenario.publish(unread);
            assertReceives(scenario.fast, unread);
            // The slow subscriber holds an unread event when the large one arrives.
            awaitReadable(scenario.slow);
            scenario.publish(large);
            assertReceives(scenario.fast, large);

            assertReceives(scenario.slow, unread);
            assertReceives(scenario.slow, large);
            scenario.publish(last);
            assertReceives(scenario.slow, last);
        }
    }

    @Test
    void d_noDropWithoutPublisherRoleFailsStartupValidation() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel(CHANNEL).setNoDrop(true).connect("inproc://subscriber-only");

        ZLinkConfigurationException failure =
                assertThrows(ZLinkConfigurationException.class, options::validate);
        assertTrue(
                failure.getMessage()
                        .contains("NoDrop and send timeout require the publisher role"));
    }

    @Test
    void publisherOptionsAreIndependentForEachPublicFanoutBuilder() {
        LowHwmBackendProvider backend = new LowHwmBackendProvider();
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("default").enablePublisher("inproc://publisher-default");
        options.addFanoutChannel("first")
                .setSendTimeout(Duration.ofMillis(75))
                .setNoDrop(true)
                .enablePublisher("inproc://publisher-first");
        options.addFanoutChannel("second")
                .enablePublisher("inproc://publisher-second")
                .setSendTimeout(Duration.ofMillis(625))
                .setNoDrop(false);
        try (ZLinkFrameworkRuntime ignored =
                ZLinkFrameworkRuntimeTestAccess.start(options, backend)) {
            assertEquals(3, backend.channels.publishers.size());
            Duration[] timeouts = {
                Duration.ofSeconds(1), Duration.ofMillis(75), Duration.ofMillis(625)
            };
            for (int index = 0; index < timeouts.length; index++) {
                var socket = backend.channels.publishers.get(index);
                assertEquals(timeouts[index], socket.options().sendTimeout());
                assertEquals(index == 1, socket.options().noDrop());
                assertEquals(Duration.ZERO, socket.options().linger());
                assertEquals(HWM_BYTES, socket.options().sendHwm());
            }
        }
    }

    @Test
    void sendTimeoutWithoutPublisherRoleFailsStartupValidation() {
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("subscriber")
                .setSendTimeout(Duration.ofMillis(75))
                .connect("inproc://subscriber-timeout");
        assertThrows(ZLinkConfigurationException.class, options::validate);
    }

    private static void fillToBackpressure(Scenario scenario) throws Exception {
        int consecutiveBackpressure = 0;
        for (int index = 0; index < MAX_FILL_ATTEMPTS * 20; index++) {
            if (!scenario.backend.tryPublishNoWait(payload(index))) {
                assertNull(receiveNow(scenario.fast));
                consecutiveBackpressure++;
                if (consecutiveBackpressure == STABLE_BACKPRESSURE_ATTEMPTS) {
                    return;
                }
                Thread.sleep(2);
                continue;
            }
            consecutiveBackpressure = 0;
            assertNotNull(receive(scenario.fast, RECEIVE_TIMEOUT));
        }
        throw new AssertionError("the slow subscriber did not reach its receive HWM");
    }

    private static String payload(int index) {
        return "record-" + index + "-" + "x".repeat(1_024);
    }

    /** Skips the warm-up events, which can still be on their way over tcp. */
    private static void assertReceives(SubSocket subscriber, String payload)
            throws InterruptedException {
        byte[] expected = new ZLinkJsonMessageSerializer().serialize(payload).bytes();
        assertArrayEquals(expected, receiveMatching(subscriber, expected, RECEIVE_TIMEOUT));
    }

    private static void awaitReadable(SubSocket subscriber) {
        try (var poller = Zlink.createPoller()) {
            poller.add(subscriber, 0, PollEventFlags.POLLIN);
            assertEquals(1, poller.wait(new PollEvents(1), RECEIVE_TIMEOUT));
        }
    }

    private static byte[] receive(SubSocket subscriber, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        byte[] received;
        while ((received = receiveNow(subscriber)) == null && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        return received;
    }

    private static byte[] receiveMatching(SubSocket subscriber, byte[] expected, Duration timeout)
            throws InterruptedException {
        long deadline = System.nanoTime() + timeout.toNanos();
        while (System.nanoTime() < deadline) {
            byte[] received = receiveNow(subscriber);
            if (received == null) {
                Thread.sleep(1);
            } else if (java.util.Arrays.equals(expected, received)) {
                return received;
            }
        }
        return null;
    }

    private static byte[] receiveNow(SubSocket subscriber) {
        try (TopicMessage received = new TopicMessage()) {
            if (!subscriber.subscribe(received, RecvFlags.DONT_WAIT)) {
                return null;
            }
            Message payload =
                    received.isSinglePart()
                            ? received.singlePartOrThrow()
                            : received.parts().get(1);
            return payload.toByteArray();
        }
    }

    private static int drainCount(SubSocket subscriber) {
        int count = 0;
        while (receiveNow(subscriber) != null) {
            count++;
        }
        return count;
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException || current instanceof ExecutionException) {
            current = current.getCause();
        }
        return current;
    }

    private static final class Scenario implements AutoCloseable {
        private final LowHwmBackendProvider backend;
        private final ZLinkFrameworkRuntime runtime;
        private final SubSocket slow;
        private final SubSocket fast;

        private Scenario(
                LowHwmBackendProvider backend,
                ZLinkFrameworkRuntime runtime,
                SubSocket slow,
                SubSocket fast) {
            this.backend = backend;
            this.runtime = runtime;
            this.slow = slow;
            this.fast = fast;
        }

        private static Scenario start(boolean configureNoDrop, boolean noDrop, Duration sendTimeout)
                throws Exception {
            return start(
                    configureNoDrop,
                    noDrop,
                    sendTimeout,
                    "inproc://fanout-nodrop-" + System.nanoTime());
        }

        private static Scenario start(
                boolean configureNoDrop, boolean noDrop, Duration sendTimeout, String bindEndpoint)
                throws Exception {
            LowHwmBackendProvider backend = new LowHwmBackendProvider();
            DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
            FanoutChannelBuilder channel =
                    options.addFanoutChannel(CHANNEL).setSendTimeout(sendTimeout);
            if (configureNoDrop) {
                channel.setNoDrop(noDrop);
            }
            channel.enablePublisher(bindEndpoint);
            ZLinkFrameworkRuntime runtime = ZLinkFrameworkRuntimeTestAccess.start(options, backend);
            String endpoint = backend.publisher().options().lastEndpoint();
            SubSocket slow = null;
            SubSocket fast = null;
            try {
                slow = backend.connectSubscriber(endpoint, TOPIC);
                fast = backend.connectSubscriber(endpoint, "top");
                Scenario scenario = new Scenario(backend, runtime, slow, fast);
                scenario.awaitSubscribers();
                return scenario;
            } catch (Throwable failure) {
                if (fast != null) fast.close();
                if (slow != null) slow.close();
                runtime.close();
                throw failure;
            }
        }

        private void publish(String payload) {
            runtime.fanout().publish(CHANNEL, TOPIC, payload).submit().toCompletableFuture().join();
        }

        private void awaitSubscribers() throws InterruptedException {
            boolean slowReady = false;
            boolean fastReady = false;
            long deadline = System.nanoTime() + RECEIVE_TIMEOUT.toNanos();
            int attempt = 0;
            while ((!slowReady || !fastReady) && System.nanoTime() < deadline) {
                publish("warmup-" + attempt++);
                slowReady |= receiveNow(slow) != null;
                fastReady |= receiveNow(fast) != null;
                if (!slowReady || !fastReady) {
                    Thread.sleep(1);
                }
            }
            assertTrue(slowReady, "the slow subscriber did not connect");
            assertTrue(fastReady, "the fast subscriber did not connect");
            drainCount(slow);
            drainCount(fast);
        }

        @Override
        public void close() {
            RuntimeException failure = null;
            try {
                fast.close();
            } catch (RuntimeException closeFailure) {
                failure = closeFailure;
            }
            try {
                slow.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else failure.addSuppressed(closeFailure);
            }
            try {
                runtime.close();
            } catch (RuntimeException closeFailure) {
                if (failure == null) failure = closeFailure;
                else failure.addSuppressed(closeFailure);
            }
            if (failure != null) throw failure;
        }
    }

    static final int SOCKET_BUFFER_BYTES = 64 * 1024;

    static final class LowHwmBackendProvider implements ZLinkBackendAdapterProvider {
        private final ZLinkJavaBackendAdapterFactory delegate =
                new ZLinkJavaBackendAdapterFactory();
        private final LowHwmChannelAdapter channels;

        LowHwmBackendProvider() {
            channels = new LowHwmChannelAdapter();
        }

        @Override
        public ZLinkChannelBackendAdapter createChannelAdapter(ZLinkBackendAdapterOptions options) {
            return channels;
        }

        @Override
        public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createSpotAdapter(options);
        }

        @Override
        public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createMeshAdapter(options);
        }

        @Override
        public ZLinkStreamBackendAdapter createStreamAdapter(ZLinkBackendAdapterOptions options) {
            return delegate.createStreamAdapter(options);
        }

        @Override
        public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                ZLinkBackendAdapterOptions options) {
            return delegate.createMonitoringAdapter(options);
        }

        private PubSocket publisher() {
            return channels.publisher();
        }

        boolean tryPublishNoWait(String payload) {
            return channels.tryPublishNoWait(payload);
        }

        private SubSocket connectSubscriber(String endpoint, String subscription) {
            return channels.connectSubscriber(endpoint, subscription);
        }
    }

    private static final class LowHwmChannelAdapter implements ZLinkChannelBackendAdapter {
        private Context context;
        private PubSocket publisher;
        private final java.util.List<PubSocket> publishers = new java.util.ArrayList<>();

        @Override
        public ZLinkBackendContext createContext() {
            context = Zlink.createContext();
            return new ZLinkJavaContext(context);
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext ignored) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext ignored) {
            throw new UnsupportedOperationException();
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext ignored, Duration sendTimeout) {
            var configured =
                    new ZLinkJavaChannelBackendAdapter()
                            .createPublisherSocket(new ZLinkJavaContext(context), sendTimeout);
            publisher = (PubSocket) ((ZLinkJavaSocketBacked) configured).nativeSocket();
            publishers.add(publisher);
            publisher.options().sendHwm(HWM_BYTES);
            // Windows enlarges the buffers of a full connection unless their size is fixed.
            publisher.options().sendBuffer(SOCKET_BUFFER_BYTES);
            return configured;
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext ignored) {
            throw new UnsupportedOperationException();
        }

        private PubSocket publisher() {
            return java.util.Objects.requireNonNull(publisher);
        }

        private boolean tryPublishNoWait(String payload) {
            try (Message message = Message.from(payload)) {
                publisher().publish(TOPIC).message(message).flags(SendFlags.DONT_WAIT).submit();
                return true;
            } catch (ZlinkSubmitException failure) {
                if (failure.getResult() == SubmitResult.BACKPRESSURED) {
                    return false;
                }
                throw failure;
            }
        }

        private SubSocket connectSubscriber(String endpoint, String subscription) {
            SubSocket subscriber = context.createSubSocket();
            subscriber.options().linger(Duration.ZERO);
            subscriber.options().recvHwm(HWM_BYTES);
            subscriber.setSubscription(subscription);
            subscriber.connect(endpoint);
            return subscriber;
        }
    }
}
