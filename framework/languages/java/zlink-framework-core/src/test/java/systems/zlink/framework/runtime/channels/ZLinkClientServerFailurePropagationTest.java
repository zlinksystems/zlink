/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReceivedTesting;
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
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.internal.ContractAccess;

import zlink.framework.channel.v1.ChannelHeaderV1;

import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.OptionalLong;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.Executor;
import java.util.concurrent.RejectedExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Verifies exact-once failure reporting and reply-once semantics across {@link
 * ZLinkApplicationExecutionScheduler.ChannelRecord#finish(Throwable)}: executor rejection ({@code
 * Slot.reject}), synchronous throw inside {@code executeClientServerRaw}, and reply-write failure
 * (both {@link RuntimeException} and {@link Error}).
 */
public final class ZLinkClientServerFailurePropagationTest {

    @Test
    void slotRejectReportsOnceAndRepliesErrorToParseableRequest() throws Exception {
        var logs = new CopyOnWriteArrayList<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level prev = logger.getLevel();
        Handler collector = logCollector(logs);
        logger.setLevel(Level.ALL);
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(collector);
        try (var queue = newQueue(4)) {
            Executor rejecting =
                    command -> {
                        throw new RejectedExecutionException("executor saturated");
                    };
            var options = new ZLinkDispatchOptionsRegistration();
            options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            var registry = new ZLinkChannelDispatchRegistry(rejecting, rejecting, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            rejecting,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());

            // Valid request rejected by executor -> 1 error reply + 1 log event.
            var replyCount = new AtomicInteger();
            var replied = new CountDownLatch(1);
            var replyCode = new AtomicReference<String>();
            var replyCorr = new AtomicReference<String>();
            var replyBody = new AtomicReference<String>();
            Received valid =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "hi", "corr-reject"),
                            parts -> {
                                replyCount.incrementAndGet();
                                var decoded =
                                        ZLinkChannelEnvelope.decodeRecord(
                                                ZLinkRecordCodec.messages(parts), false);
                                replyCode.set(decoded.header().errorCode());
                                replyCorr.set(decoded.header().correlationId());
                                replyBody.set(
                                        StandardCharsets.UTF_8
                                                .decode(decoded.payload())
                                                .toString());
                                replied.countDown();
                            });
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", valid, permit));
            assertTrue(
                    replied.await(5, TimeUnit.SECONDS), "Slot.reject must reply to valid request");
            awaitClosedAndZeroPermits(valid, queue);
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(1, replyCount.get(), "Slot.reject must reply once to parseable request");
            assertEquals("internal_failure", replyCode.get());
            assertEquals("corr-reject", replyCorr.get());
            assertEquals("null", replyBody.get());
            assertEquals(
                    1,
                    logs.stream()
                            .filter(
                                    m ->
                                            m.contains("event_id=zlink.dispatch_error")
                                                    && m.contains("action=reply_error"))
                            .count(),
                    "must report Slot.reject once: " + logs);

            // Corrupt request rejected by executor -> 0 replies + 1 drop log event.
            logs.clear();
            var badReplies = new AtomicInteger();
            Received corrupt =
                    singlePartRequest(
                            ZLinkRecordCodec.message(
                                    ZLinkRecordCodec.CHANNEL,
                                    2,
                                    t -> t.put(new byte[] {(byte) 0xFF, (byte) 0xFF}),
                                    0,
                                    t -> {}),
                            parts -> badReplies.incrementAndGet());
            var p2 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", corrupt, p2));
            awaitClosedAndZeroPermits(corrupt, queue);
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(0, badReplies.get(), "unparseable request must not receive reply");
            assertEquals(
                    1,
                    logs.stream()
                            .filter(
                                    m ->
                                            m.contains("event_id=zlink.dispatch_error")
                                                    && m.contains("action=drop"))
                            .count(),
                    "must report corrupt Slot.reject once as drop: " + logs);

            registry.sealClosingAdmission();
            registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(collector);
            logger.setLevel(prev);
        }
    }

    @Test
    void syncExceptionInExecuteClientServerRawReportsOnceAndRepliesError() throws Exception {
        var logs = new CopyOnWriteArrayList<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level prev = logger.getLevel();
        Handler collector = logCollector(logs);
        logger.setLevel(Level.ALL);
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(collector);
        try (var queue = newQueue(4)) {
            var workers = new ZLinkManualDispatchExecutor();
            var options = new ZLinkDispatchOptionsRegistration();
            options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            Map<String, ChannelRequestHandlerRegistration> throwingRequests = throwingMap();
            registry.registerClientServer("orders", Map.of(), throwingRequests);
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());

            var replyCount = new AtomicInteger();
            var replyCode = new AtomicReference<String>();
            var replyCorr = new AtomicReference<String>();
            var replyBody = new AtomicReference<String>();
            Received req =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "hi", "corr-sync"),
                            parts -> {
                                replyCount.incrementAndGet();
                                var decoded =
                                        ZLinkChannelEnvelope.decodeRecord(
                                                ZLinkRecordCodec.messages(parts), false);
                                replyCode.set(decoded.header().errorCode());
                                replyCorr.set(decoded.header().correlationId());
                                replyBody.set(
                                        StandardCharsets.UTF_8
                                                .decode(decoded.payload())
                                                .toString());
                            });
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", req, permit));
            workers.drain();
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(1, replyCount.get(), "sync throw must reply once to parseable request");
            assertEquals("internal_failure", replyCode.get());
            assertEquals("corr-sync", replyCorr.get());
            assertEquals("null", replyBody.get());
            assertTrue(ReceivedTesting.isClosed(req));
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(
                    1,
                    logs.stream()
                            .filter(
                                    m ->
                                            m.contains("event_id=zlink.dispatch_error")
                                                    && m.contains("action=reply_error"))
                            .count(),
                    "must report sync exception once: " + logs);

            registry.sealClosingAdmission();
            registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(collector);
            logger.setLevel(prev);
        }
    }

    @Test
    void replyWriteFailureReportsOnceWithoutSecondReply() throws Exception {
        var logs = new CopyOnWriteArrayList<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level prev = logger.getLevel();
        Handler collector = logCollector(logs);
        logger.setLevel(Level.ALL);
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(collector);
        try (var queue = newQueue(4)) {
            var workers = new ZLinkManualDispatchExecutor();
            var options = new ZLinkDispatchOptionsRegistration();
            options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer(
                    "orders",
                    Map.of(),
                    Map.of(
                            "Echo",
                            new ChannelRequestHandlerRegistration(
                                    EchoHandler.class,
                                    SamplePayload.class,
                                    SamplePayload.class,
                                    "Echo",
                                    List.of())));
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());

            // Case A: reply throws RuntimeException -> 1 attempt, 1 drop log, no 2nd reply.
            var runtimeAttempts = new AtomicInteger();
            Received rtReq =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "rt", "corr-rt"),
                            parts -> {
                                runtimeAttempts.incrementAndGet();
                                throw new RuntimeException("broken reply path");
                            });
            var p1 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", rtReq, p1));
            workers.drain();
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(1, runtimeAttempts.get(), "must not retry reply after RuntimeException");
            assertTrue(ReceivedTesting.isClosed(rtReq));
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(
                    1,
                    logs.stream()
                            .filter(
                                    m ->
                                            m.contains("event_id=zlink.dispatch_error")
                                                    && m.contains("reason=reply_path_missing")
                                                    && m.contains("action=drop"))
                            .count(),
                    "must report RuntimeException reply failure once: " + logs);

            // Case B: reply throws Error -> escapes .handle() into finish(failure); 1 attempt, 1
            // log.
            logs.clear();
            var errorAttempts = new AtomicInteger();
            Received errReq =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "err", "corr-err"),
                            parts -> {
                                errorAttempts.incrementAndGet();
                                throw new Error("fatal reply write");
                            });
            var p2 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", errReq, p2));
            workers.drain();
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(1, errorAttempts.get(), "must not send a second reply after Error");
            assertTrue(ReceivedTesting.isClosed(errReq));
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(
                    1,
                    logs.stream()
                            .filter(
                                    m ->
                                            m.contains("event_id=zlink.dispatch_error")
                                                    && m.contains("action=drop"))
                            .count(),
                    "must report Error reply failure once: " + logs);

            registry.sealClosingAdmission();
            registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(collector);
            logger.setLevel(prev);
        }
    }

    @Test
    void clientServerFailureRepliesObserveReleasedPermitsAtSubmission() throws Exception {
        for (String failure :
                List.of(
                        "malformed",
                        "missing",
                        "sync-filter",
                        "async-filter",
                        "sync-short-circuit",
                        "async-short-circuit",
                        "drain")) {
            try (var queue = newQueue(4)) {
                var workers = new ZLinkManualDispatchExecutor();
                var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
                PendingFilterStage pendingFailure =
                        failure.equals("async-filter") ? new PendingFilterStage() : null;
                if (pendingFailure != null) AsynchronousFailureFilter.install(pendingFailure);
                Map<String, ChannelRequestHandlerRegistration> handlers;
                List<Class<? extends ZLinkHandlerFilter>> filters =
                        switch (failure) {
                            case "sync-filter" -> List.of(SynchronousFailureFilter.class);
                            case "async-filter" -> List.of(AsynchronousFailureFilter.class);
                            case "sync-short-circuit" ->
                                    List.of(SynchronousShortCircuitFilter.class);
                            case "async-short-circuit" ->
                                    List.of(AsynchronousShortCircuitFilter.class);
                            default -> List.of();
                        };
                EchoHandler.calls.set(0);
                if (failure.equals("missing")) {
                    handlers = Map.of();
                } else {
                    handlers =
                            Map.of(
                                    "Echo",
                                    new ChannelRequestHandlerRegistration(
                                            EchoHandler.class,
                                            SamplePayload.class,
                                            SamplePayload.class,
                                            "Echo"));
                }
                registry.registerClientServer("orders", Map.of(), handlers);
                if (failure.equals("drain")) registry.sealClosingAdmission();
                var errors =
                        new ZLinkDispatchErrorReporter(
                                new ZLinkDispatchOptionsRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                Runnable::run);
                var reporter =
                        new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
                var invoker =
                        new ZLinkChannelHandlerInvoker(
                                new ZLinkJsonMessageSerializer(),
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                workers,
                                filters);
                var dispatcher =
                        new ZLinkChannelMessageDispatcher(
                                registry, invoker, reporter, errors.flow());
                var atReply = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
                var replyCode = new AtomicReference<String>();
                var replySubmitted = new CountDownLatch(1);
                Message requestPart =
                        failure.equals("malformed")
                                ? malformedEncodedRequest("corr-malformed")
                                : encodedRequest("orders", "Echo", "input", "corr-" + failure);
                Received request =
                        singlePartRequest(
                                requestPart,
                                parts -> {
                                    atReply.set(queue.snapshot());
                                    replyCode.set(
                                            ZLinkChannelEnvelope.decodeRecord(
                                                            ZLinkRecordCodec.messages(parts), false)
                                                    .header()
                                                    .errorCode());
                                    replySubmitted.countDown();
                                });
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);

                dispatcher.dispatchClientServerRaw("orders", request, permit);
                workers.drain();

                if (pendingFailure != null) {
                    assertTrue(
                            pendingFailure.downstreamAttached.await(2, TimeUnit.SECONDS),
                            "async filter has its downstream continuation");
                    assertEquals(1L, queue.snapshot().permitsInUse(), failure);
                    Thread completionThread =
                            new Thread(
                                    () ->
                                            pendingFailure.completeExceptionally(
                                                    new IllegalStateException(
                                                            "async filter failure")),
                                    "client-server-filter-failure-completion");
                    completionThread.start();
                    completionThread.join(TimeUnit.SECONDS.toMillis(2));
                    assertTrue(!completionThread.isAlive(), "filter completion returned");
                }

                assertTrue(replySubmitted.await(2, TimeUnit.SECONDS), failure);
                assertEquals(0, atReply.get().permitsInUse(), failure);
                assertEquals(0, atReply.get().queuedApplicationJobs(), failure);
                assertEquals(0, queue.snapshot().permitsInUse(), failure);
                assertEquals(0, queue.snapshot().queuedApplicationJobs(), failure);
                if (failure.endsWith("short-circuit")) {
                    assertEquals("rejected", replyCode.get());
                    assertEquals(0, EchoHandler.calls.get(), "filter did not call next");
                }
                registry.sealClosingAdmission();
                registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
            }
        }
    }

    @Test
    void clientServerNoReplySendStillReturnsItsPermit() throws Exception {
        try (var queue = newQueue(2)) {
            var workers = new ZLinkManualDispatchExecutor();
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer(
                    "orders",
                    Map.of(
                            "Send",
                            new ChannelSendHandlerRegistration(
                                    EchoSendHandler.class, SamplePayload.class, "Send", List.of())),
                    Map.of());
            var errors =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(
                            registry,
                            invoker,
                            new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration()),
                            errors.flow());
            EchoSendHandler.sent = new AtomicInteger();
            var atHandler = new AtomicReference<Long>();
            var handlerEntered = new CountDownLatch(1);
            EchoSendHandler.onEnter =
                    () -> {
                        atHandler.set(queue.snapshot().permitsInUse());
                        handlerEntered.countDown();
                    };
            var request = new Received();
            ContractAccess.receivedPopulateRoutedSinglePart(
                    request,
                    RoutingId.from("client").toBytes(),
                    encodedCommand("orders", "Send", "send"),
                    1L,
                    false,
                    null,
                    null);
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);

            assertTrue(dispatcher.dispatchClientServerRaw("orders", request, permit));
            workers.drain();

            assertTrue(handlerEntered.await(2, TimeUnit.SECONDS));
            assertEquals(0L, atHandler.get(), "one-way handler starts after permit release");
            assertEquals(1, EchoSendHandler.sent.get());
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(0, queue.snapshot().queuedApplicationJobs());
            registry.sealClosingAdmission();
            registry.awaitQuiescence().toCompletableFuture().get(2, TimeUnit.SECONDS);
            EchoSendHandler.onEnter = () -> {};
        }
    }

    @Test
    void receiveTimeClientServerRejectRepliesAfterPermitRelease() throws Exception {
        try (var queue = newQueue(1)) {
            var workers = new ZLinkManualDispatchExecutor();
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            registry.sealClosingAdmission();
            var errors =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(
                            registry,
                            new ZLinkChannelHandlerInvoker(
                                    new ZLinkJsonMessageSerializer(),
                                    new ZLinkCodecRegistration(),
                                    ZLinkHandlerActivator.reflection(),
                                    workers,
                                    List.of()),
                            new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration()),
                            errors.flow());
            var atReply = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
            var submitted = new CountDownLatch(1);
            Received request =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "input", "corr-receive-reject"),
                            parts -> {
                                atReply.set(queue.snapshot());
                                Message.closeAll(parts);
                                submitted.countDown();
                            });
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            permit.queued();

            assertEquals(false, dispatcher.dispatchClientServerRaw("orders", request, permit));
            assertTrue(submitted.await(2, TimeUnit.SECONDS));
            assertEquals(0, atReply.get().permitsInUse());
            assertEquals(0, atReply.get().queuedApplicationJobs());
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(0, queue.snapshot().queuedApplicationJobs());
        }
    }

    @Test
    void stagedClientServerRejectRepliesAfterRecordPermitRelease() throws Exception {
        try (var queue = newQueue(1)) {
            var workers = new ZLinkManualDispatchExecutor();
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            var errors =
                    new ZLinkDispatchErrorReporter(
                            new ZLinkDispatchOptionsRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run);
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(
                            registry,
                            new ZLinkChannelHandlerInvoker(
                                    new ZLinkJsonMessageSerializer(),
                                    new ZLinkCodecRegistration(),
                                    ZLinkHandlerActivator.reflection(),
                                    workers,
                                    List.of()),
                            new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration()),
                            errors.flow());
            var atReply = new AtomicReference<ZLinkApplicationJobQueue.Snapshot>();
            var submitted = new CountDownLatch(1);
            Received request =
                    singlePartRequest(
                            encodedRequest("orders", "Echo", "input", "corr-batch-reject"),
                            parts -> {
                                atReply.set(queue.snapshot());
                                Message.closeAll(parts);
                                submitted.countDown();
                            });
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            var staged = dispatcher.stageClientServerRaw("orders", request, permit);
            permit.queued();

            registry.sealClosingAdmission();
            dispatcher.flushClientServerBatch("orders", new java.util.ArrayList<>(List.of(staged)));

            assertTrue(submitted.await(2, TimeUnit.SECONDS));
            assertEquals(0, atReply.get().permitsInUse());
            assertEquals(0, atReply.get().queuedApplicationJobs());
            assertEquals(0, queue.snapshot().permitsInUse());
            assertEquals(0, queue.snapshot().queuedApplicationJobs());
        }
    }

    private static void awaitClosedAndZeroPermits(Received received, ZLinkApplicationJobQueue queue)
            throws InterruptedException {
        long deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5);
        while ((!ReceivedTesting.isClosed(received) || queue.snapshot().permitsInUse() != 0)
                && System.nanoTime() < deadline) {
            Thread.sleep(5);
        }
        assertTrue(ReceivedTesting.isClosed(received), "received must be closed");
        assertEquals(0, queue.snapshot().permitsInUse(), "permitsInUse must be 0");
    }

    private static ZLinkApplicationJobQueue newQueue(long max) {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.of(max),
                new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, 1));
    }

    private static Message encodedRequest(
            String channel, String packetName, String text, String correlationId) {
        byte[] head =
                ChannelHeaderV1.ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName(channel)
                        .setMessageName(packetName)
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId(correlationId)
                        .build()
                        .toByteArray();
        byte[] body = ("{\"text\":\"" + text + "\"}").getBytes(StandardCharsets.UTF_8);
        return ZLinkRecordCodec.message(
                ZLinkRecordCodec.CHANNEL,
                head.length,
                t -> t.put(head),
                body.length,
                t -> t.put(body));
    }

    private static Message malformedEncodedRequest(String correlationId) {
        byte[] head =
                ChannelHeaderV1.ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                        .setChannelName("orders")
                        .setMessageName("Echo")
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .setCorrelationId(correlationId)
                        .build()
                        .toByteArray();
        byte[] body = "{".getBytes(StandardCharsets.UTF_8);
        return ZLinkRecordCodec.message(
                ZLinkRecordCodec.CHANNEL,
                head.length,
                t -> t.put(head),
                body.length,
                t -> t.put(body));
    }

    private static Message encodedCommand(String channel, String packetName, String text) {
        byte[] head =
                ChannelHeaderV1.ChannelHeader.newBuilder()
                        .setKindValue(ZLinkChannelEnvelope.KIND_COMMAND)
                        .setChannelName(channel)
                        .setMessageName(packetName)
                        .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                        .build()
                        .toByteArray();
        byte[] body = ("{\"text\":\"" + text + "\"}").getBytes(StandardCharsets.UTF_8);
        return ZLinkRecordCodec.message(
                ZLinkRecordCodec.CHANNEL,
                head.length,
                t -> t.put(head),
                body.length,
                t -> t.put(body));
    }

    private static Received singlePartRequest(
            Message part, java.util.function.Consumer<List<Message>> reply) {
        Received rec = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec,
                RoutingId.from("client").toBytes(),
                part,
                1L,
                true,
                (parts, flags) -> reply.accept(parts),
                null);
        ContractAccess.receivedSetReplyTokenOwner(rec, rec);
        return rec;
    }

    private static <T> Map<String, T> throwingMap() {
        return new AbstractMap<>() {
            @Override
            public T get(Object key) {
                throw new IllegalStateException("handler lookup boom");
            }

            @Override
            public Set<Entry<String, T>> entrySet() {
                return Set.of();
            }
        };
    }

    private static Handler logCollector(CopyOnWriteArrayList<String> logs) {
        return new Handler() {
            @Override
            public void publish(LogRecord record) {
                if (record != null && record.getMessage() != null) {
                    logs.add(record.getMessage());
                }
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
    }

    public record SamplePayload(String text) {}

    private static final class PendingFilterStage extends CompletableFuture<Object> {
        final CountDownLatch downstreamAttached = new CountDownLatch(1);

        @Override
        public <T> CompletableFuture<T> newIncompleteFuture() {
            downstreamAttached.countDown();
            return new CompletableFuture<>();
        }
    }

    public static final class EchoHandler
            implements ZLinkRequestHandler<SamplePayload, SamplePayload> {
        private static final AtomicInteger calls = new AtomicInteger();

        @Override
        public CompletionStage<SamplePayload> handle(
                SamplePayload request, ZLinkMessageContext context) {
            calls.incrementAndGet();
            return CompletableFuture.completedFuture(request);
        }
    }

    public static final class EchoSendHandler implements ZLinkSendHandler<SamplePayload> {
        private static AtomicInteger sent = new AtomicInteger();
        private static volatile Runnable onEnter = () -> {};

        @Override
        public CompletionStage<Void> handle(SamplePayload message, ZLinkMessageContext context) {
            onEnter.run();
            sent.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class SynchronousFailureFilter implements ZLinkHandlerFilter {
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            throw new IllegalStateException("sync filter failure");
        }
    }

    public static final class AsynchronousFailureFilter implements ZLinkHandlerFilter {
        private static final AtomicReference<PendingFilterStage> PENDING = new AtomicReference<>();

        static void install(PendingFilterStage stage) {
            PENDING.set(stage);
        }

        @SuppressWarnings("unchecked")
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return (CompletionStage<T>) PENDING.getAndSet(null);
        }
    }

    public static final class SynchronousShortCircuitFilter implements ZLinkHandlerFilter {
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class AsynchronousShortCircuitFilter implements ZLinkHandlerFilter {
        @Override
        public <T> CompletionStage<T> invoke(
                ZLinkHandlerFilterContext context, ZLinkHandlerFilterNext<T> next) {
            return CompletableFuture.supplyAsync(() -> null);
        }
    }
}
