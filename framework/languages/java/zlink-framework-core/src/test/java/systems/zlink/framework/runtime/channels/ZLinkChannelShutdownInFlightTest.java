package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertInstanceOf;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendDealerSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSubscriberSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;

/** Channel teardown must observe binding completion before destroying resources. */
final class ZLinkChannelShutdownInFlightTest {
    private static final long WAIT_SECONDS = 30;

    @Test
    void closeObservesInFlightBeaconPublishBeforeClosingNativeResources() throws Exception {
        List<String> events = new CopyOnWriteArrayList<>();
        CountDownLatch entered = new CountDownLatch(1);
        CountDownLatch release = new CountDownLatch(1);
        BlockingChannelBackend backend = new BlockingChannelBackend(events, entered, release);
        DefaultZLinkFrameworkOptions options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("fanout").enablePublisher("inproc://c1876-beacon");

        var scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform()
                                .daemon()
                                .name("channel-shutdown-test-timeout")
                                .factory());
        CompletableFuture<Void> waiting = new CompletableFuture<>();
        ExecutorService executor = ZLinkChannelRuntime.createInfrastructureExecutor();
        ZLinkChannelRuntime runtime =
                new ZLinkChannelRuntime(
                        backend,
                        backend.createContext(),
                        true,
                        null,
                        null,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.services(),
                        null,
                        (ignoredBackend, ignoredKey) ->
                                (ignoredSubmission, ignoredCleanup) -> {
                                    throw new AssertionError("unexpected one-way admission");
                                },
                        System::nanoTime,
                        java.util.concurrent.locks.LockSupport::parkNanos,
                        scheduler,
                        observeExecutor(executor, waiting, false));
        CompletableFuture<Void> closing = null;
        try {
            assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            closing =
                    runtime.closeAsync(System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS))
                            .toCompletableFuture();
            CompletableFuture.anyOf(waiting, closing).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(closing.isDone(), "close completed before the binding returned");
            assertFalse(backend.publisher.closed.get());
            assertFalse(backend.context.closed.get());
        } finally {
            release.countDown();
            if (closing != null) closing.get(WAIT_SECONDS, TimeUnit.SECONDS);
            else runtime.close();
            assertTrue(executor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
        }
        assertTrue(backend.publisher.closed.get());
        assertTrue(backend.context.closed.get());
        events.forEach(event -> System.out.println("[c1876-channel] " + event));

        assertEquals(
                0,
                backend.publisher.closedWhileInFlight.get(),
                "publisher socket was closed while its beacon publish was in flight");
        assertEquals(
                0,
                backend.context.closedWhileInFlight.get(),
                "owned context was closed while a beacon publish was in flight");
        assertEquals(
                0,
                backend.publisher.useAfterClose.get(),
                "released beacon publish touched an already closed publisher/context");
    }

    @Test
    void expiredExecutorSettlementDoesNotCloseInFlightResources() throws Exception {
        var events = new CopyOnWriteArrayList<String>();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var backend = new BlockingChannelBackend(events, entered, release);
        var options = new DefaultZLinkFrameworkOptions();
        options.addFanoutChannel("fanout").enablePublisher("inproc://c1876-expired");
        var waiting = new CompletableFuture<Void>();
        ExecutorService executor = ZLinkChannelRuntime.createInfrastructureExecutor();
        var scheduler =
                Executors.newSingleThreadScheduledExecutor(
                        Thread.ofPlatform()
                                .daemon()
                                .name("channel-shutdown-expired-timeout")
                                .factory());
        var runtime =
                new ZLinkChannelRuntime(
                        backend,
                        backend.createContext(),
                        true,
                        null,
                        null,
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.services(),
                        null,
                        (ignoredBackend, ignoredKey) ->
                                (ignoredSubmission, ignoredCleanup) -> {
                                    throw new AssertionError("unexpected one-way admission");
                                },
                        System::nanoTime,
                        java.util.concurrent.locks.LockSupport::parkNanos,
                        scheduler,
                        observeExecutor(executor, waiting, true));
        CompletableFuture<Void> closing = null;
        try {
            assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            closing =
                    runtime.closeAsync(System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS))
                            .toCompletableFuture();
            CompletableFuture.anyOf(waiting, closing).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertFalse(
                    closing.isDone(), "expired deadline must still observe binding termination");
            assertFalse(backend.publisher.closed.get());
            assertFalse(backend.context.closed.get());
        } finally {
            release.countDown();
            if (closing != null)
                closing.handle((ignored, failure) -> null).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertTrue(executor.awaitTermination(WAIT_SECONDS, TimeUnit.SECONDS));
            runtime.close();
        }
        var result = closing;
        var failure =
                assertThrows(
                        ExecutionException.class, () -> result.get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertInstanceOf(TimeoutException.class, failure.getCause());
        assertTrue(backend.publisher.closed.get());
        assertTrue(backend.context.closed.get());
        assertEquals(0, backend.publisher.useAfterClose.get());
    }

    /**
     * Core refuses to close a ROUTER while a reply waits in it, and its context then waits for that
     * socket without end. An expired stop no longer waits for the handlers, so the reply submit
     * itself has to hold the close back.
     */
    @Test
    void expiredCloseClosesTheRouterAfterTheReplySubmitReturned() throws Exception {
        var router = new ReplyingRouter();
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen(0);
        var runtime =
                new ZLinkChannelRuntime(
                        router.backend(),
                        options.registration(),
                        new ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.services());
        CompletableFuture<Void> closing = null;
        var replying = CompletableFuture.runAsync(() -> router.replyThrough(runtime));
        try {
            assertTrue(router.entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            closing =
                    runtime.closeAsync(System.nanoTime() - TimeUnit.SECONDS.toNanos(1))
                            .toCompletableFuture();
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
            // The close refuses later replies right before it waits for this one.
            while (!closing.isDone() && !router.refusesReplies(runtime)) {
                assertTrue(System.nanoTime() < deadline, "close did not reach the replies");
                Thread.sleep(1);
            }
            assertEquals(0, router.refusedCloses.get(), "router was closed under a reply");
            assertFalse(closing.isDone(), "close completed before the reply returned");
            assertFalse(router.closed.get());
        } finally {
            router.release.countDown();
            replying.get(WAIT_SECONDS, TimeUnit.SECONDS);
            if (closing != null)
                closing.handle((ignored, failure) -> null).get(WAIT_SECONDS, TimeUnit.SECONDS);
            runtime.close();
        }
        assertEquals(0, router.refusedCloses.get());
        assertTrue(router.closed.get());
    }

    private static ExecutorService observeExecutor(
            ExecutorService executor, CompletableFuture<Void> waiting, boolean expired) {
        var waits = new AtomicInteger();
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("awaitTermination")) {
                                if (expired && waits.getAndIncrement() == 0) return false;
                                waiting.complete(null);
                            }
                            try {
                                return method.invoke(executor, arguments);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    private static final class BlockingChannelBackend implements ZLinkChannelBackendAdapter {
        final RecordingContext context;
        final BlockingPublisher publisher;

        BlockingChannelBackend(
                List<String> events, CountDownLatch entered, CountDownLatch release) {
            this.publisher = new BlockingPublisher(events, entered, release);
            this.context = new RecordingContext(events, publisher);
            this.publisher.context = context;
        }

        @Override
        public ZLinkBackendContext createContext() {
            return context;
        }

        @Override
        public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException("dealer is not part of this fixture");
        }

        @Override
        public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException("router is not part of this fixture");
        }

        @Override
        public ZLinkBackendPublisherSocket createPublisherSocket(
                ZLinkBackendContext context, Duration sendTimeout) {
            return publisher;
        }

        @Override
        public ZLinkBackendSubscriberSocket createSubscriberSocket(ZLinkBackendContext context) {
            throw new UnsupportedOperationException("subscriber is not part of this fixture");
        }
    }

    /** Holds its first reply submit and, as Core does, refuses to close during it. */
    private static final class ReplyingRouter {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicInteger refusedCloses = new AtomicInteger();
        private final CountDownLatch woken = new CountDownLatch(1);
        private final AtomicInteger submits = new AtomicInteger();
        private final AtomicBoolean inFlight = new AtomicBoolean();
        private final ZLinkBackendRouterSocket socket =
                (ZLinkBackendRouterSocket)
                        Proxy.newProxyInstance(
                                ZLinkBackendRouterSocket.class.getClassLoader(),
                                new Class<?>[] {ZLinkBackendRouterSocket.class},
                                (proxy, method, arguments) ->
                                        switch (method.getName()) {
                                            case "name" -> "router";
                                            case "lastEndpoint" -> "tcp://127.0.0.1:1";
                                            case "sendTimeout" -> Duration.ofSeconds(1);
                                            case "peerWeight" -> 100;
                                            case "maxMessageSize" -> 0L;
                                            case "waitForReadable" -> {
                                                woken.await(
                                                        ((Duration) arguments[0]).toNanos(),
                                                        TimeUnit.NANOSECONDS);
                                                yield false;
                                            }
                                            case "wakeReceive" -> {
                                                woken.countDown();
                                                yield null;
                                            }
                                            case "close" -> {
                                                close();
                                                yield null;
                                            }
                                            case "hashCode" -> System.identityHashCode(proxy);
                                            case "equals" -> proxy == arguments[0];
                                            default -> null;
                                        });

        ZLinkChannelBackendAdapter backend() {
            var publisher = new BlockingPublisher(new CopyOnWriteArrayList<>(), entered, release);
            return new ZLinkChannelBackendAdapter() {
                @Override
                public ZLinkBackendContext createContext() {
                    return new RecordingContext(new CopyOnWriteArrayList<>(), publisher);
                }

                @Override
                public ZLinkBackendDealerSocket createDealerSocket(ZLinkBackendContext context) {
                    throw new UnsupportedOperationException("dealer is not part of this fixture");
                }

                @Override
                public ZLinkBackendRouterSocket createRouterSocket(ZLinkBackendContext context) {
                    return socket;
                }

                @Override
                public ZLinkBackendPublisherSocket createPublisherSocket(
                        ZLinkBackendContext context, Duration sendTimeout) {
                    throw new UnsupportedOperationException(
                            "publisher is not part of this fixture");
                }

                @Override
                public ZLinkBackendSubscriberSocket createSubscriberSocket(
                        ZLinkBackendContext context) {
                    throw new UnsupportedOperationException(
                            "subscriber is not part of this fixture");
                }
            };
        }

        void replyThrough(ZLinkChannelRuntime runtime) {
            var received =
                    new ZLinkBackendReceived(
                            Optional.of(RoutingId.from("gone-client")),
                            Optional.empty(),
                            Optional.of(1L),
                            List.of(),
                            this::submit);
            runtime.dispatchReporter.replyAndClose(socket, received, Message.from("late"));
        }

        boolean refusesReplies(ZLinkChannelRuntime runtime) {
            try {
                replyThrough(runtime);
                return false;
            } catch (ZLinkFrameworkException refused) {
                assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, refused.kind());
                return true;
            }
        }

        private void submit(List<Message> parts) {
            if (submits.getAndIncrement() != 0) return;
            inFlight.set(true);
            entered.countDown();
            try {
                assertTrue(release.await(WAIT_SECONDS, TimeUnit.SECONDS));
            } catch (InterruptedException interrupted) {
                throw new AssertionError(interrupted);
            } finally {
                inFlight.set(false);
            }
        }

        private void close() {
            if (inFlight.get()) {
                refusedCloses.incrementAndGet();
                throw new ZlinkCloseException(CloseResult.BUSY);
            }
            closed.set(true);
        }
    }

    private static final class RecordingContext implements ZLinkBackendContext {
        private final List<String> events;
        private final BlockingPublisher publisher;
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicInteger closedWhileInFlight = new AtomicInteger();

        RecordingContext(List<String> events, BlockingPublisher publisher) {
            this.events = events;
            this.publisher = publisher;
        }

        @Override
        public String name() {
            return "context";
        }

        @Override
        public void shutdown() {
            events.add("native: context.shutdown, publish in flight=" + publisher.inFlight.get());
        }

        @Override
        public void close() {
            boolean inFlight = publisher.inFlight.get();
            if (inFlight) closedWhileInFlight.incrementAndGet();
            closed.set(true);
            events.add("native: context.close, publish in flight=" + inFlight);
        }
    }

    private static final class BlockingPublisher implements ZLinkBackendPublisherSocket {
        private final List<String> events;
        private final CountDownLatch entered;
        private final CountDownLatch release;
        private final AtomicBoolean first = new AtomicBoolean(true);
        RecordingContext context;
        final AtomicBoolean inFlight = new AtomicBoolean();
        final AtomicBoolean closed = new AtomicBoolean();
        final AtomicInteger closedWhileInFlight = new AtomicInteger();
        final AtomicInteger useAfterClose = new AtomicInteger();

        BlockingPublisher(List<String> events, CountDownLatch entered, CountDownLatch release) {
            this.events = events;
            this.entered = entered;
            this.release = release;
        }

        @Override
        public String name() {
            return "publisher";
        }

        @Override
        public void bind(String endpoint) {}

        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setNoDrop(boolean noDrop) {}

        @Override
        public boolean publish(String topic, List<Message> parts, SendFlags flags) {
            if (!first.compareAndSet(true, false)) {
                return true;
            }
            // Models the window after the binding's open check and before the native send
            // returns: the handle has been read and the call is inside the native library.
            inFlight.set(true);
            events.add("binding: beacon publish entered on " + Thread.currentThread().getName());
            entered.countDown();
            boolean interrupted = false;
            while (true) {
                try {
                    release.await();
                    break;
                } catch (InterruptedException ignored) {
                    interrupted = true;
                }
            }
            boolean socketClosed = closed.get();
            boolean contextClosed = context.closed.get();
            if (socketClosed || contextClosed) useAfterClose.incrementAndGet();
            events.add(
                    "binding: beacon publish resumed, publisher closed="
                            + socketClosed
                            + ", context closed="
                            + contextClosed
                            + ", interrupted="
                            + interrupted);
            inFlight.set(false);
            if (interrupted) Thread.currentThread().interrupt();
            return true;
        }

        @Override
        public void close() {
            boolean busy = inFlight.get();
            if (busy) closedWhileInFlight.incrementAndGet();
            closed.set(true);
            events.add("native: publisher.close, publish in flight=" + busy);
        }
    }
}
