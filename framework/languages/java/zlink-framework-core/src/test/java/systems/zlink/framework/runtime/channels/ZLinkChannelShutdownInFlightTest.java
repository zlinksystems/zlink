package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertThrows;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;
import org.junit.jupiter.params.ParameterizedTest;
import org.junit.jupiter.params.provider.EnumSource;
import org.junit.jupiter.params.provider.ValueSource;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.CloseResult;
import systems.zlink.contracts.errors.ZlinkCloseException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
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
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.internal.ContractAccess;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.List;
import java.util.Map;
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
import java.util.function.Consumer;

/** Channel teardown must observe binding completion before destroying resources. */
final class ZLinkChannelShutdownInFlightTest {
    private static final long WAIT_SECONDS = 30;
    private static final long CLOSE_GRACE_MILLIS = 300;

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
                        observeExecutor(executor, waiting, false, false));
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

    @ParameterizedTest
    @ValueSource(booleans = {false, true})
    void expiredExecutorSettlementDoesNotCloseInFlightResources(boolean interruptWait)
            throws Exception {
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
                        observeExecutor(executor, waiting, true, interruptWait));
        CompletableFuture<Void> closing = null;
        try {
            assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            closing =
                    runtime.closeAsync(System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS))
                            .toCompletableFuture();
            CompletableFuture.anyOf(waiting, closing).get(WAIT_SECONDS, TimeUnit.SECONDS);
            assertAwaitsSubmissions(closing);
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
        assertEquals(
                interruptWait ? InterruptedException.class : TimeoutException.class,
                failure.getCause().getClass());
        assertTrue(backend.publisher.closed.get());
        assertTrue(backend.context.closed.get());
        assertEquals(0, backend.publisher.useAfterClose.get());
    }

    /** A ROUTER closes after every reply submission inside the binding has returned. */
    @ParameterizedTest
    @EnumSource(ReplyPath.class)
    void expiredCloseClosesTheRouterAfterTheReplySubmitReturned(ReplyPath path) throws Exception {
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
        var replying = CompletableFuture.runAsync(() -> router.replyThrough(runtime, path));
        try {
            assertTrue(router.entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            var submissionDeadline = new CountDownLatch(1);
            closing =
                    runtime.closeAsync(System.nanoTime() - 1, submissionDeadline::countDown)
                            .toCompletableFuture();
            assertTrue(
                    submissionDeadline.await(WAIT_SECONDS, TimeUnit.SECONDS),
                    "a reply inside the binding triggers the submission deadline callback");
            assertTrue(router.refusesReplies(runtime, path), "close seals socket submissions");
            assertFalse(
                    router.closeCalled.await(CLOSE_GRACE_MILLIS, TimeUnit.MILLISECONDS),
                    "router was closed under a reply");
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

    @Test
    void interruptedSubmissionWaitRunsTheDeadlineCallbackBeforeItWaitsOn() throws Exception {
        var router = new ReplyingRouter();
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen(0);
        var backend = router.backend();
        var closer = new CompletableFuture<Thread>();
        ExecutorService executor = ZLinkChannelRuntime.createInfrastructureExecutor();
        var observed =
                (ExecutorService)
                        Proxy.newProxyInstance(
                                ExecutorService.class.getClassLoader(),
                                new Class<?>[] {ExecutorService.class},
                                (proxy, method, arguments) -> {
                                    if (method.getName().equals("shutdown"))
                                        closer.complete(Thread.currentThread());
                                    return method.invoke(executor, arguments);
                                });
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
                        Executors.newSingleThreadScheduledExecutor(
                                Thread.ofPlatform().daemon().factory()),
                        observed);
        CompletableFuture<Void> closing;
        var replying =
                CompletableFuture.runAsync(() -> router.replyThrough(runtime, ReplyPath.RECEIVED));
        try {
            assertTrue(router.entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
            var submissionDeadline = new CountDownLatch(1);
            closing =
                    runtime.closeAsync(
                                    System.nanoTime() + TimeUnit.HOURS.toNanos(1),
                                    submissionDeadline::countDown)
                            .toCompletableFuture();
            var closeThread = closer.get(WAIT_SECONDS, TimeUnit.SECONDS);
            awaitSubmissionWait(closeThread);
            closeThread.interrupt();
            assertTrue(submissionDeadline.await(WAIT_SECONDS, TimeUnit.SECONDS));
            assertAwaitsSubmissions(closing);
            assertFalse(router.closed.get());
        } finally {
            router.release.countDown();
            replying.get(WAIT_SECONDS, TimeUnit.SECONDS);
        }
        var failure =
                assertThrows(
                        ExecutionException.class,
                        () -> closing.get(WAIT_SECONDS, TimeUnit.SECONDS));
        assertEquals(InterruptedException.class, failure.getCause().getClass());
        assertTrue(router.closed.get());
    }

    /** Returns once the close waits for the submissions inside the binding. */
    private static void awaitSubmissionWait(Thread closeThread) throws TimeoutException {
        long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
        while (System.nanoTime() < limit) {
            var frames = closeThread.getStackTrace();
            for (int index = 1; index < frames.length; index++) {
                if (frames[index].getMethodName().equals("closeCore")
                        && frames[index - 1].getMethodName().equals("get")) {
                    return;
                }
            }
            Thread.yield();
        }
        throw new TimeoutException("observe the wait for submissions inside the binding");
    }

    @Test
    void closeAwaitsBothReplyAndPublishSubmissions() throws Exception {
        var router = new ReplyingRouter();
        var entered = new CountDownLatch(1);
        var release = new CountDownLatch(1);
        var publisher = new BlockingPublisher(new CopyOnWriteArrayList<>(), entered, release);
        var options = new DefaultZLinkFrameworkOptions();
        options.addClientServerChannel("orders").server().listen(0);
        options.addFanoutChannel("events").enablePublisher("inproc://channel-submit-close");
        publisher.applicationOnly = true;
        ReplyPath replyPath = ReplyPath.RECEIVED;
        try (var runtime =
                        new ZLinkChannelRuntime(
                                router.backend(publisher),
                                options.registration(),
                                new ZLinkJsonMessageSerializer(),
                                ZLinkHandlerActivator.services());
                var payload = Message.from("event")) {
            var replying =
                    CompletableFuture.runAsync(() -> router.replyThrough(runtime, replyPath));
            var publishing =
                    CompletableFuture.runAsync(
                            () ->
                                    new PublishCall(
                                                    runtime.callRuntimeForCalls(),
                                                    publisher,
                                                    "events",
                                                    payload)
                                            .submit()
                                            .toCompletableFuture()
                                            .join());
            try {
                assertTrue(router.entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
                assertTrue(entered.await(WAIT_SECONDS, TimeUnit.SECONDS));
                var closing = runtime.closeAsync(System.nanoTime() - 1).toCompletableFuture();
                long limit = System.nanoTime() + TimeUnit.SECONDS.toNanos(WAIT_SECONDS);
                while (!router.refusesReplies(runtime, replyPath)) {
                    assertTrue(System.nanoTime() < limit, "close seals socket submissions");
                    Thread.onSpinWait();
                }
                try {
                    assertAwaitsSubmissions(closing);
                    router.release.countDown();
                    replying.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    assertAwaitsSubmissions(closing);
                } finally {
                    release.countDown();
                    router.release.countDown();
                    publishing.get(WAIT_SECONDS, TimeUnit.SECONDS);
                    closing.handle((ignored, failure) -> null).get(WAIT_SECONDS, TimeUnit.SECONDS);
                }
                assertEquals(0, router.refusedCloses.get());
                assertEquals(0, publisher.closedWhileInFlight.get());
            } finally {
                release.countDown();
                router.release.countDown();
            }
        }
    }

    private static void assertAwaitsSubmissions(CompletableFuture<Void> closing) {
        assertThrows(
                TimeoutException.class,
                () -> closing.get(100, TimeUnit.MILLISECONDS),
                "a socket closes after submissions inside the binding return");
    }

    private static ExecutorService observeExecutor(
            ExecutorService executor,
            CompletableFuture<Void> waiting,
            boolean expired,
            boolean interruptWait) {
        var waits = new AtomicInteger();
        return (ExecutorService)
                Proxy.newProxyInstance(
                        ExecutorService.class.getClassLoader(),
                        new Class<?>[] {ExecutorService.class},
                        (proxy, method, arguments) -> {
                            if (method.getName().equals("awaitTermination")) {
                                if (expired && waits.getAndIncrement() == 0) return false;
                                waiting.complete(null);
                                if (interruptWait) throw new InterruptedException("executor wait");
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

    /** The places that submit a reply to the binding. */
    private enum ReplyPath {
        CLIENT_SERVER,
        RECEIVED,
        RECEIVED_ERROR,
        ROUTER_ERROR
    }

    /** Holds its first reply submit and, as Core does, refuses to close during it. */
    private static final class ReplyingRouter {
        final CountDownLatch entered = new CountDownLatch(1);
        final CountDownLatch release = new CountDownLatch(1);
        final CountDownLatch closeCalled = new CountDownLatch(1);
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
                                            case "reply" -> {
                                                submit();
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
            return backend(publisher);
        }

        ZLinkChannelBackendAdapter backend(BlockingPublisher publisher) {
            return new ZLinkChannelBackendAdapter() {
                @Override
                public ZLinkBackendContext createContext() {
                    publisher.context =
                            new RecordingContext(new CopyOnWriteArrayList<>(), publisher);
                    return publisher.context;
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
                    return publisher;
                }

                @Override
                public ZLinkBackendSubscriberSocket createSubscriberSocket(
                        ZLinkBackendContext context) {
                    throw new UnsupportedOperationException(
                            "subscriber is not part of this fixture");
                }
            };
        }

        void replyThrough(ZLinkChannelRuntime runtime, ReplyPath path) {
            var replies = runtime.dispatchReporter;
            switch (path) {
                case CLIENT_SERVER -> {
                    var request =
                            ZLinkChannelEnvelope.create(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "orders",
                                    "Late",
                                    ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                    null,
                                    Map.of(),
                                    null);
                    replies.replyRawMessageAndClose(
                            null,
                            clientServerRequest(),
                            replies.encodeRegisteredReply(
                                    request,
                                    ZLinkFrameworkMultipartView.owned(Message.from("late")),
                                    null,
                                    null,
                                    ZLinkDispatchErrorSurface.CHANNEL),
                            request,
                            null);
                }
                case RECEIVED ->
                        replies.replyAndClose(
                                socket, request(parts -> submit()), Message.from("late"));
                case RECEIVED_ERROR -> replyError(replies, request(parts -> submit()));
                case ROUTER_ERROR -> replyError(replies, request(null));
            }
        }

        private void replyError(
                ZLinkChannelDispatchReporter replies, ZLinkBackendReceived received) {
            replies.replyError(
                    socket,
                    received,
                    ZLinkDispatchErrorSurface.CHANNEL,
                    ZLinkDispatchMessageKind.REQUEST,
                    ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                    "Late",
                    "orders",
                    "gone-client",
                    new IllegalStateException("late"));
        }

        private static ZLinkBackendReceived request(Consumer<List<Message>> reply) {
            return new ZLinkBackendReceived(
                    Optional.of(RoutingId.from("gone-client")),
                    Optional.empty(),
                    Optional.of(1L),
                    List.of(),
                    reply);
        }

        private Received clientServerRequest() {
            var received = new Received();
            ContractAccess.receivedPopulateRoutedSinglePart(
                    received,
                    RoutingId.from("gone-client").toBytes(),
                    Message.from("request"),
                    1L,
                    true,
                    (parts, flags) -> submit(),
                    null);
            ContractAccess.receivedSetReplyTokenOwner(received, received);
            return received;
        }

        boolean refusesReplies(ZLinkChannelRuntime runtime, ReplyPath path) {
            try {
                replyThrough(runtime, path);
                return false;
            } catch (ZLinkFrameworkException refused) {
                assertEquals(ZLinkFrameworkErrorKind.SHUTTING_DOWN, refused.kind());
                return true;
            }
        }

        private void submit() {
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
            closeCalled.countDown();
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
        boolean applicationOnly;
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
            if ((applicationOnly && flags == SendFlags.DONT_WAIT)
                    || !first.compareAndSet(true, false)) {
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
