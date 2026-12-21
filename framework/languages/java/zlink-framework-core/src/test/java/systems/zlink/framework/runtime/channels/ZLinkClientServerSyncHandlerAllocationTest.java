package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkHandlerFilterContext;
import systems.zlink.framework.ZLinkHandlerFilterNext;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;
import systems.zlink.framework.testsupport.ChildJvm;
import systems.zlink.framework.testsupport.JfrAllocations;

import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;

/**
 * Verifies that unfiltered synchronous ClientServer send and request handlers allocate zero {@code
 * CompletableFuture$UniHandle} and {@code CompletableFuture$UniWhenComplete} stages, while async
 * and filtered handlers keep their existing contracts.
 */
public final class ZLinkClientServerSyncHandlerAllocationTest {
    private static final int WARMUP = 200;
    private static final int SAMPLES = 100;

    public static final class SyncSendHandler implements ZLinkSendHandler<String> {
        static final AtomicInteger COUNT = new AtomicInteger();
        static volatile CountDownLatch latch;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            COUNT.incrementAndGet();
            CountDownLatch current = latch;
            if (current != null) current.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SyncRequestHandler implements ZLinkRequestHandler<String, String> {
        static final AtomicInteger COUNT = new AtomicInteger();
        static volatile CountDownLatch latch;

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            COUNT.incrementAndGet();
            CountDownLatch current = latch;
            if (current != null) current.countDown();
            return CompletableFuture.completedFuture("ok:" + request);
        }
    }

    public static final class AsyncRequestHandler implements ZLinkRequestHandler<String, String> {
        static volatile CompletableFuture<String> pending;

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            CompletableFuture<String> future = new CompletableFuture<>();
            pending = future;
            return future;
        }
    }

    public static final class CountingFilter implements ZLinkHandlerFilter {
        static final AtomicInteger INVOCATIONS = new AtomicInteger();

        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            INVOCATIONS.incrementAndGet();
            return next.invoke();
        }
    }

    public static final class CompletedMinimalStageSendHandler implements ZLinkSendHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            return CompletableFuture.completedStage(null);
        }
    }

    public static final class IncompleteMinimalStageSendHandler
            implements ZLinkSendHandler<String> {
        static volatile CompletableFuture<Void> backing;

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            CompletableFuture<Void> f = new CompletableFuture<>();
            backing = f;
            return f.minimalCompletionStage();
        }
    }

    public static final class ThrowingSendHandler implements ZLinkSendHandler<String> {
        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            throw new IllegalStateException("boom-send");
        }
    }

    public static final class ThrowingRequestHandler implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            throw new IllegalStateException("boom-req");
        }
    }

    public static final class FailingCloseHandler
            implements ZLinkSendHandler<String>, AutoCloseable {
        static final RuntimeException HANDLER_FAILURE = new IllegalStateException("handler-fail");
        static final RuntimeException CLOSE_FAILURE = new IllegalStateException("close-fail");

        @Override
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            return CompletableFuture.failedFuture(HANDLER_FAILURE);
        }

        @Override
        public void close() {
            throw CLOSE_FAILURE;
        }
    }

    public static final class SyncNestedRejectedRequestHandler
            implements ZLinkRequestHandler<String, String> {
        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return CompletableFuture.failedFuture(
                    new java.util.concurrent.CompletionException(
                            new java.util.concurrent.CompletionException(
                                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                                    .REJECTED,
                                            "nested-rejected"))));
        }
    }

    public static final class AsyncNestedRejectedRequestHandler
            implements ZLinkRequestHandler<String, String> {
        static volatile CompletableFuture<String> pending;

        @Override
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            CompletableFuture<String> f = new CompletableFuture<>();
            pending = f;
            return f;
        }
    }

    @Test
    void unfilteredSyncClientServerHandlersAllocateZeroUniHandleAndUniWhenComplete()
            throws Exception {
        ChildJvm.runInAllocationJvm(getClass());
    }

    @Test
    void asyncAndFilteredHandlersPreserveCompletionAndFilterContracts() throws Exception {
        CountingFilter.INVOCATIONS.set(0);
        AsyncRequestHandler.pending = null;
        AtomicInteger replies = new AtomicInteger();
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers);
        registry.registerClientServer(
                "async",
                Map.of(),
                Map.of(
                        "AsyncReq",
                        new ChannelRequestHandlerRegistration(
                                AsyncRequestHandler.class,
                                String.class,
                                String.class,
                                "AsyncReq",
                                List.of())));
        var activations = new ZLinkTrackingHandlerActivator();
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        activations,
                        Runnable::run,
                        List.of(CountingFilter.class));
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            Received received =
                    newReceived(
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            "async",
                            "AsyncReq",
                            "hello",
                            Optional.of(7L),
                            parts -> {
                                replies.incrementAndGet();
                                parts.forEach(Message::close);
                            });
            assertTrue(dispatcher.dispatchClientServerRaw("async", received, permit));
            workers.drain();
            assertNotNull(AsyncRequestHandler.pending);
            assertEquals(1, CountingFilter.INVOCATIONS.get());
            assertEquals(0, replies.get());
            AsyncRequestHandler.pending.complete("done");
            awaitCount(replies, 1);
            awaitClosed(activations, 1);
        }
    }

    @Test
    void minimalStageCompletesWithoutUnsupportedOperationAndWaitsBeforeClosing()
            throws Exception {
        IncompleteMinimalStageSendHandler.backing = null;
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers);
        registry.registerClientServer(
                "min",
                Map.of(
                        "DoneMin",
                        new ChannelSendHandlerRegistration(
                                CompletedMinimalStageSendHandler.class,
                                String.class,
                                "DoneMin",
                                List.of()),
                        "PendingMin",
                        new ChannelSendHandlerRegistration(
                                IncompleteMinimalStageSendHandler.class,
                                String.class,
                                "PendingMin",
                                List.of())),
                Map.of());
        var activations = new ZLinkTrackingHandlerActivator();
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        activations,
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var p1 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "min",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    "min",
                                    "DoneMin",
                                    "a",
                                    Optional.empty(),
                                    null),
                            p1));
            workers.drain();
            awaitClosed(activations, 1);

            var p2 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "min",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    "min",
                                    "PendingMin",
                                    "b",
                                    Optional.empty(),
                                    null),
                            p2));
            workers.drain();
            assertNotNull(IncompleteMinimalStageSendHandler.backing);
            assertEquals(1, activations.closed.get());
            IncompleteMinimalStageSendHandler.backing.complete(null);
            awaitClosed(activations, 2);
        }
    }

    @Test
    void synchronousRuntimeExceptionReportsSendErrorAndRepliesRequestError() throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers);
        registry.registerClientServer(
                "err",
                Map.of(
                        "ThrowSend",
                        new ChannelSendHandlerRegistration(
                                ThrowingSendHandler.class, String.class, "ThrowSend", List.of())),
                Map.of(
                        "ThrowReq",
                        new ChannelRequestHandlerRegistration(
                                ThrowingRequestHandler.class,
                                String.class,
                                String.class,
                                "ThrowReq",
                                List.of())));
        var activations = new ZLinkTrackingHandlerActivator();
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        activations,
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());
        AtomicInteger replies = new AtomicInteger();

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var p1 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "err",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    "err",
                                    "ThrowSend",
                                    "s",
                                    Optional.empty(),
                                    null),
                            p1));
            var p2 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "err",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "err",
                                    "ThrowReq",
                                    "r",
                                    Optional.of(9L),
                                    parts -> {
                                        replies.incrementAndGet();
                                        parts.forEach(Message::close);
                                    }),
                            p2));
            workers.drain();
            awaitCount(replies, 1);
            awaitClosed(activations, 2);
        }
    }

    @Test
    void handlerFailureAndCloseFailurePreserveSuppressed() {
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var reg =
                new ChannelSendHandlerRegistration(
                        FailingCloseHandler.class, String.class, "FailClose", List.of());
        var stage =
                invoker.invokeSendHandler(
                                "sup",
                                reg,
                                java.nio.ByteBuffer.wrap(
                                        "x".getBytes(java.nio.charset.StandardCharsets.UTF_8)))
                        .toCompletableFuture();
        assertTrue(stage.isCompletedExceptionally());
        Throwable primary = stage.exceptionNow();
        assertEquals(FailingCloseHandler.HANDLER_FAILURE, primary);
        assertEquals(1, primary.getSuppressed().length);
        assertEquals(FailingCloseHandler.CLOSE_FAILURE, primary.getSuppressed()[0]);
    }

    @Test
    void fastPathReporterFailureReturnsFailedStageInsteadOfThrowing() throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var registry = new ZLinkChannelDispatchRegistry(new ZLinkManualDispatchExecutor());
        registry.registerClientServer(
                "repfail",
                Map.of(
                        "ThrowSend",
                        new ChannelSendHandlerRegistration(
                                ThrowingSendHandler.class, String.class, "ThrowSend", List.of())),
                Map.of(
                        "ThrowReq",
                        new ChannelRequestHandlerRegistration(
                                ThrowingRequestHandler.class,
                                String.class,
                                String.class,
                                "ThrowReq",
                                List.of())));
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        // Null inner reporter causes errors.report/replyError to throw NullPointerException on the
        // fast path.
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(null, null),
                        errors.flow());

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var p1 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var sendRecord =
                    new ZLinkApplicationExecutionScheduler.ChannelRecord(
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    "repfail",
                                    "ThrowSend",
                                    "s",
                                    Optional.empty(),
                                    null),
                            p1,
                            null,
                            null,
                            Runnable::run,
                            r -> CompletableFuture.completedFuture(null),
                            null);
            try {
                CompletionStage<Void> sendStage =
                        dispatcher.executeClientServerRaw("repfail", sendRecord);
                assertTrue(
                        sendStage.toCompletableFuture().isCompletedExceptionally(),
                        "send fast path must return failed stage when reporter throws");
            } finally {
                sendRecord.finish(null);
            }

            var p2 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            var reqRecord =
                    new ZLinkApplicationExecutionScheduler.ChannelRecord(
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "repfail",
                                    "ThrowReq",
                                    "r",
                                    Optional.of(5L),
                                    parts -> parts.forEach(Message::close)),
                            p2,
                            null,
                            null,
                            Runnable::run,
                            r -> CompletableFuture.completedFuture(null),
                            null);
            try {
                CompletionStage<Void> reqStage =
                        dispatcher.executeClientServerRaw("repfail", reqRecord);
                assertTrue(
                        reqStage.toCompletableFuture().isCompletedExceptionally(),
                        "request fast path must return failed stage when reporter throws");
            } finally {
                reqRecord.finish(null);
            }
        }
    }

    @Test
    void nestedCompletionExceptionMatchesSyncAndAsyncErrorClassification() throws Exception {
        AsyncNestedRejectedRequestHandler.pending = null;
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers);
        registry.registerClientServer(
                "nest",
                Map.of(),
                Map.of(
                        "SyncNest",
                        new ChannelRequestHandlerRegistration(
                                SyncNestedRejectedRequestHandler.class,
                                String.class,
                                String.class,
                                "SyncNest",
                                List.of()),
                        "AsyncNest",
                        new ChannelRequestHandlerRegistration(
                                AsyncNestedRejectedRequestHandler.class,
                                String.class,
                                String.class,
                                "AsyncNest",
                                List.of())));
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());
        var syncReply = new java.util.concurrent.atomic.AtomicReference<String>();
        var asyncReply = new java.util.concurrent.atomic.AtomicReference<String>();

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var p1 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "nest",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "nest",
                                    "SyncNest",
                                    "s",
                                    Optional.of(1L),
                                    parts -> {
                                        syncReply.set(extractErrorCode(parts));
                                        parts.forEach(Message::close);
                                    }),
                            p1));
            var p2 =
                    queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                            .toCompletableFuture()
                            .join();
            assertTrue(
                    dispatcher.dispatchClientServerRaw(
                            "nest",
                            newReceived(
                                    ZLinkChannelEnvelope.KIND_REQUEST,
                                    "nest",
                                    "AsyncNest",
                                    "a",
                                    Optional.of(2L),
                                    parts -> {
                                        asyncReply.set(extractErrorCode(parts));
                                        parts.forEach(Message::close);
                                    }),
                            p2));
            workers.drain();
            assertNotNull(AsyncNestedRejectedRequestHandler.pending);
            AsyncNestedRejectedRequestHandler.pending.completeExceptionally(
                    new java.util.concurrent.CompletionException(
                            new java.util.concurrent.CompletionException(
                                    new systems.zlink.framework.errors.ZLinkFrameworkException(
                                            systems.zlink.framework.errors.ZLinkFrameworkErrorKind
                                                    .REJECTED,
                                            "nested-rejected"))));
            long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
            while ((syncReply.get() == null || asyncReply.get() == null)
                    && System.nanoTime() < deadline) {
                Thread.sleep(1);
            }
            assertNotNull(syncReply.get());
            assertEquals(syncReply.get(), asyncReply.get());
        }
    }

    private static String extractErrorCode(List<Message> parts) {
        var ranges =
                ZLinkRecordCodec.decode(parts.getFirst().dataBuffer())
                        .requireKind(ZLinkRecordCodec.CHANNEL);
        var record = ZLinkChannelEnvelope.decodeRecord(ranges, false);
        var payload = new byte[record.payload().remaining()];
        record.payload().duplicate().get(payload);
        return new String(payload, java.nio.charset.StandardCharsets.UTF_8);
    }

    public static void main(String[] args) throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.OFF);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var registry = new ZLinkChannelDispatchRegistry(Runnable::run);
        registry.registerClientServer(
                "sync",
                Map.of(
                        "SyncSend",
                        new ChannelSendHandlerRegistration(
                                SyncSendHandler.class, String.class, "SyncSend", List.of())),
                Map.of(
                        "SyncReq",
                        new ChannelRequestHandlerRegistration(
                                SyncRequestHandler.class,
                                String.class,
                                String.class,
                                "SyncReq",
                                List.of())));
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkStringMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker,
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());

        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(16),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            CountDownLatch warmupSend = new CountDownLatch(WARMUP);
            CountDownLatch warmupReq = new CountDownLatch(WARMUP);
            SyncSendHandler.latch = warmupSend;
            SyncRequestHandler.latch = warmupReq;
            for (int i = 0; i < WARMUP; i++) {
                dispatchSend(dispatcher, queue);
                dispatchRequest(dispatcher, queue);
            }
            assertTrue(warmupSend.await(5, TimeUnit.SECONDS));
            assertTrue(warmupReq.await(5, TimeUnit.SECONDS));

            CountDownLatch sampleSend = new CountDownLatch(SAMPLES);
            CountDownLatch sampleReq = new CountDownLatch(SAMPLES);
            SyncSendHandler.latch = sampleSend;
            SyncRequestHandler.latch = sampleReq;
            int sendBefore = SyncSendHandler.COUNT.get();
            int reqBefore = SyncRequestHandler.COUNT.get();

            List<JfrAllocations.Event> events =
                    JfrAllocations.record(
                            () -> {
                                for (int i = 0; i < SAMPLES; i++) {
                                    dispatchSend(dispatcher, queue);
                                    dispatchRequest(dispatcher, queue);
                                }
                                assertTrue(sampleSend.await(5, TimeUnit.SECONDS));
                                assertTrue(sampleReq.await(5, TimeUnit.SECONDS));
                            });

            assertEquals(SAMPLES, SyncSendHandler.COUNT.get() - sendBefore);
            assertEquals(SAMPLES, SyncRequestHandler.COUNT.get() - reqBefore);

            long uniHandle =
                    JfrAllocations.count(
                            events,
                            e ->
                                    "java.util.concurrent.CompletableFuture$UniHandle"
                                            .equals(e.type()));
            long uniWhenComplete =
                    JfrAllocations.count(
                            events,
                            e ->
                                    "java.util.concurrent.CompletableFuture$UniWhenComplete"
                                            .equals(e.type()));
            String handleFrame =
                    ZLinkChannelMessageDispatcher.class.getName() + ".executeClientServerRaw";
            String whenCompleteFrame =
                    ZLinkChannelHandlerInvoker.class.getName() + ".invokeWithFilters";
            String uniHandleStageFrame = CompletableFuture.class.getName() + ".uniHandleStage";
            String uniWhenCompleteStageFrame =
                    CompletableFuture.class.getName() + ".uniWhenCompleteStage";
            long dispatcherHandleStages =
                    JfrAllocations.count(
                            events,
                            e ->
                                    CompletableFuture.class.getName().equals(e.type())
                                            && e.frames().contains(handleFrame)
                                            && e.frames().contains(uniHandleStageFrame));
            long invokerWhenCompleteStages =
                    JfrAllocations.count(
                            events,
                            e ->
                                    CompletableFuture.class.getName().equals(e.type())
                                            && e.frames().contains(whenCompleteFrame)
                                            && e.frames().contains(uniWhenCompleteStageFrame));
            System.out.printf(
                    "SYNC_HANDLER samples=%d uniHandle=%d uniWhenComplete=%d"
                            + " dispatcherHandleStages=%d invokerWhenCompleteStages=%d%n",
                    SAMPLES,
                    uniHandle,
                    uniWhenComplete,
                    dispatcherHandleStages,
                    invokerWhenCompleteStages);
            assertEquals(0L, uniHandle, "unfiltered sync handlers must allocate 0 UniHandle");
            assertEquals(
                    0L,
                    uniWhenComplete,
                    "unfiltered sync handlers must allocate 0 UniWhenComplete");
            assertEquals(
                    0L,
                    dispatcherHandleStages,
                    "unfiltered sync handlers must allocate 0 .handle() CompletableFuture stages");
            assertEquals(
                    0L,
                    invokerWhenCompleteStages,
                    "unfiltered sync handlers must allocate 0 .whenComplete() CompletableFuture"
                            + " stages");
        }
    }

    private static void dispatchSend(
            ZLinkChannelMessageDispatcher dispatcher, ZLinkApplicationJobQueue queue) {
        var permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .join();
        Received received =
                newReceived(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "sync",
                        "SyncSend",
                        "s",
                        Optional.empty(),
                        null);
        assertTrue(dispatcher.dispatchClientServerRaw("sync", received, permit));
    }

    private static void dispatchRequest(
            ZLinkChannelMessageDispatcher dispatcher, ZLinkApplicationJobQueue queue) {
        var permit =
                queue.acquire(ZLinkApplicationJobQueue.Origin.REMOTE)
                        .toCompletableFuture()
                        .join();
        Received received =
                newReceived(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        "sync",
                        "SyncReq",
                        "r",
                        Optional.of(1L),
                        parts -> parts.forEach(Message::close));
        assertTrue(dispatcher.dispatchClientServerRaw("sync", received, permit));
    }

    private static Received newReceived(
            int kind,
            String channel,
            String packet,
            String body,
            Optional<Long> requestSeq,
            java.util.function.Consumer<List<Message>> reply) {
        var logicalParts =
                ZLinkChannelEnvelope.encode(
                        ZLinkChannelEnvelope.create(
                                kind,
                                channel,
                                packet,
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from(body));
        var backend =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        requestSeq,
                        ZLinkRecordCodec.channelMessage(logicalParts),
                        reply,
                        () -> {});
        return ZLinkTestReceived.fromBackend(backend);
    }

    private static void awaitCount(AtomicInteger value, int expected) throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (value.get() < expected && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertEquals(expected, value.get());
    }

    private static void awaitClosed(ZLinkTrackingHandlerActivator activations, int expected)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(2);
        while (activations.closed.get() < expected && System.nanoTime() < deadline) {
            Thread.sleep(1);
        }
        assertEquals(expected, activations.closed.get());
    }
}
