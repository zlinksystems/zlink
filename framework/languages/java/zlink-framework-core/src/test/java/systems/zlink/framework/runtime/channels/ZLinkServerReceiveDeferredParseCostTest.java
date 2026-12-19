/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertFalse;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.contracts.messaging.ReceivedTesting;
import systems.zlink.contracts.sockets.ReceiveFlowState;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.testsupport.JfrAllocations;
import systems.zlink.internal.ContractAccess;

import zlink.framework.channel.v1.ChannelHeaderV1;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.CountDownLatch;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Executors;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Consumer;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Tests for ClientServer server receive path (C11+C10) and RouteMesh {@code reply-route-remains}
 * alignment.
 */
public final class ZLinkServerReceiveDeferredParseCostTest {
    private static final int SAMPLES = 200;

    @Test
    void routeMeshHeaderDecodeFailureRepliesOnlyWhenParseableWithValidCorrelationId() {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
        registry.registerRoute("routes", Map.of(), Map.of());
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkJsonMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var dispatcher =
                new ZLinkChannelRouteDispatcher(
                        null, registry, invoker, reporter, errors.flow(), null, ignored -> null);

        var records = new CopyOnWriteArrayList<String>();
        var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler logHandler = logCollector(records);
        logger.setLevel(Level.ALL);
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(logHandler);
        try {
            assertRouteDroppedWithoutReply(
                    dispatcher, new byte[] {(byte) 0xFF, (byte) 0xFF}, records);
            for (String badCorr : List.of("", "bad\u00E9corr", "a\0b", "x".repeat(65))) {
                byte[] badHead =
                        ChannelHeaderV1.ChannelHeader.newBuilder()
                                .setKindValue(0)
                                .setChannelName("routes")
                                .setMessageName("SampleRequest")
                                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                .setCorrelationId(badCorr)
                                .build()
                                .toByteArray();
                assertRouteDroppedWithoutReply(dispatcher, badHead, records);
            }

            records.clear();
            byte[] validHead =
                    ChannelHeaderV1.ChannelHeader.newBuilder()
                            .setKindValue(0)
                            .setChannelName("routes")
                            .setMessageName("SampleRequest")
                            .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                            .setCorrelationId("corr-valid")
                            .build()
                            .toByteArray();
            Message headPart = Message.from(validHead);
            Message bodyPart = Message.from("{}");
            var replyPartCount = new AtomicInteger();
            var replyErrorCode = new AtomicReference<String>();
            var replyCorrelation = new AtomicReference<String>();
            var replyBody = new AtomicReference<String>();
            var closeCount = new AtomicInteger();
            var received =
                    new ZLinkBackendReceived(
                            ZLinkBackendRequestResult.OK,
                            Optional.of(RoutingId.from("client")),
                            Optional.empty(),
                            Optional.of(9L),
                            List.of(headPart, bodyPart),
                            parts -> {
                                replyPartCount.set(parts.size());
                                var header =
                                        ZLinkChannelEnvelope.decodeHeader(
                                                parts.get(0).dataBuffer().duplicate(), false);
                                assertTrue(header.isError());
                                replyErrorCode.set(header.errorCode());
                                replyCorrelation.set(header.correlationId());
                                replyBody.set(
                                        StandardCharsets.UTF_8
                                                .decode(parts.get(1).dataBuffer().duplicate())
                                                .toString());
                            },
                            () -> {
                                closeCount.incrementAndGet();
                                headPart.close();
                                bodyPart.close();
                            });
            dispatcher.dispatch("routes", null, received);
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(
                    2, replyPartCount.get(), "valid correlation must receive 2-part RouteMesh reply");
            assertEquals("protocol_error", replyErrorCode.get());
            assertEquals("corr-valid", replyCorrelation.get());
            assertEquals("null", replyBody.get());
            assertEquals(
                    1,
                    records.stream()
                            .filter(
                                    msg ->
                                            msg.contains("reason=invalid_frame")
                                                    && msg.contains("action=reply_error"))
                            .count());
        } finally {
            ZLinkTelemetryTestFence.awaitIdle();
            logger.removeHandler(logHandler);
            logger.setLevel(previousLevel);
        }
    }

    @Test
    void deferredWorkerHeaderDecodeFailureRepliesOnlyWhenParseableWithValidCorrelationId()
            throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
        var workers = new ZLinkManualDispatchExecutor();
        try (var queue = newQueue(8)) {
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());
            var records = new CopyOnWriteArrayList<String>();
            var logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
            Level previousLevel = logger.getLevel();
            Handler logHandler = logCollector(records);
            logger.setLevel(Level.ALL);
            ZLinkTelemetryTestFence.awaitIdle();
            logger.addHandler(logHandler);
            try {
                assertDeferredDroppedWithoutReply(
                        dispatcher, workers, queue, new byte[] {(byte) 0xFF, (byte) 0xFF}, records);
                for (String badCorr : List.of("", "bad\u00E9corr", "a\0b", "x".repeat(65))) {
                    byte[] badHead =
                            ChannelHeaderV1.ChannelHeader.newBuilder()
                                    .setKindValue(0)
                                    .setChannelName("orders")
                                    .setMessageName("SampleRequest")
                                    .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                    .setCorrelationId(badCorr)
                                    .build()
                                    .toByteArray();
                    assertDeferredDroppedWithoutReply(dispatcher, workers, queue, badHead, records);
                }

                records.clear();
                byte[] validHead =
                        ChannelHeaderV1.ChannelHeader.newBuilder()
                                .setKindValue(0)
                                .setChannelName("orders")
                                .setMessageName("SampleRequest")
                                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                .setCorrelationId("corr-valid")
                                .build()
                                .toByteArray();
                var replyPartCount = new AtomicInteger();
                var replyKind = new AtomicInteger();
                var replyErrorCode = new AtomicReference<String>();
                var replyCorrelation = new AtomicReference<String>();
                var replyBody = new AtomicReference<String>();
                var closeCount = new AtomicInteger();
                Received rec =
                        singlePartRequest(
                                channelFrame(validHead),
                                parts -> {
                                    replyPartCount.set(parts.size());
                                    var ranges = ZLinkRecordCodec.messages(parts);
                                    replyKind.set(ranges.kind());
                                    var decoded = ZLinkChannelEnvelope.decodeRecord(ranges, false);
                                    assertTrue(decoded.header().isError());
                                    replyErrorCode.set(decoded.header().errorCode());
                                    replyCorrelation.set(decoded.header().correlationId());
                                    replyBody.set(
                                            StandardCharsets.UTF_8
                                                    .decode(decoded.payload())
                                                    .toString());
                                },
                                closeCount::incrementAndGet);
                var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
                assertTrue(dispatcher.dispatchClientServerRaw("orders", rec, permit));
                assertEquals(0, replyPartCount.get(), "header must not be decoded before worker runs");
                assertFalse(ReceivedTesting.isClosed(rec));
                workers.drain();
                ZLinkTelemetryTestFence.awaitIdle();

                assertEquals(1, replyPartCount.get());
                assertEquals(ZLinkRecordCodec.CHANNEL, replyKind.get());
                assertEquals("protocol_error", replyErrorCode.get());
                assertEquals("corr-valid", replyCorrelation.get());
                assertEquals("null", replyBody.get());
                assertTrue(ReceivedTesting.isClosed(rec));
                assertEquals(0, queue.snapshot().permitsInUse());
                assertEquals(
                        1,
                        records.stream()
                                .filter(
                                        msg ->
                                                msg.contains("reason=invalid_frame")
                                                        && msg.contains("action=reply_error"))
                                .count());
            } finally {
                ZLinkTelemetryTestFence.awaitIdle();
                logger.removeHandler(logHandler);
                logger.setLevel(previousLevel);
            }
        }
    }

    @Test
    void closingRejectionRepliesOnlyWhenParseableWithValidCorrelationIdAndClosesOnce()
            throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
        var workers = new ZLinkManualDispatchExecutor();
        try (var queue = newQueue(8)) {
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            registry.sealClosingAdmission();
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());

            // Parseable request with valid correlation_id -> SHUTTING_DOWN error reply.
            var replyCode = new AtomicReference<String>();
            var replyBody = new AtomicReference<String>();
            var replyCorr = new AtomicReference<String>();
            var closed = new AtomicInteger();
            byte[] validReqHead =
                    ChannelHeaderV1.ChannelHeader.newBuilder()
                            .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                            .setChannelName("orders")
                            .setMessageName("SampleRequest")
                            .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                            .setCorrelationId("corr-closing")
                            .build()
                            .toByteArray();
            Received valid =
                    singlePartRequest(
                            channelFrame(validReqHead),
                            parts -> {
                                var record =
                                        ZLinkChannelEnvelope.decodeRecord(
                                                ZLinkRecordCodec.messages(parts), false);
                                replyCode.set(record.header().errorCode());
                                replyCorr.set(record.header().correlationId());
                                replyBody.set(
                                        StandardCharsets.UTF_8.decode(record.payload()).toString());
                            },
                            closed::incrementAndGet);
            try (var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)) {
                assertFalse(dispatcher.dispatchClientServerRaw("orders", valid, permit));
            }
            assertEquals("shutting_down", replyCode.get());
            assertEquals("corr-closing", replyCorr.get());
            assertEquals("null", replyBody.get());
            assertTrue(ReceivedTesting.isClosed(valid));
            assertEquals(0, queue.snapshot().permitsInUse());

            // Corrupt request during shutdown -> no reply, closed once.
            var corruptReplies = new AtomicInteger();
            var corruptClosed = new AtomicInteger();
            Received corrupt =
                    singlePartRequest(
                            channelFrame(new byte[] {(byte) 0xFF, (byte) 0xFF}),
                            parts -> corruptReplies.incrementAndGet(),
                            corruptClosed::incrementAndGet);
            try (var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)) {
                assertFalse(dispatcher.dispatchClientServerRaw("orders", corrupt, permit));
            }
            assertEquals(0, corruptReplies.get());
            assertTrue(ReceivedTesting.isClosed(corrupt));
            assertEquals(0, queue.snapshot().permitsInUse());
        }
    }

    @Test
    void shutdownOverlapClosesEveryReceivedAndPermitExactlyOnce() throws Exception {
        for (int round = 0; round < 20; round++) {
            try (ExecutorService workers = Executors.newFixedThreadPool(2);
                    ExecutorService producers = Executors.newFixedThreadPool(2);
                    var queue = newQueue(64)) {
                var options = new ZLinkDispatchOptionsRegistration();
                var errors =
                        new ZLinkDispatchErrorReporter(
                                options, ZLinkHandlerActivator.reflection(), Runnable::run);
                var reporter =
                        new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
                var registry = new ZLinkChannelDispatchRegistry(workers, workers, 2);
                registry.registerClientServer(
                        "orders",
                        Map.of(
                                "SampleSend",
                                new ChannelSendHandlerRegistration(
                                        NoopSendHandler.class,
                                        SamplePayload.class,
                                        "SampleSend",
                                        List.of())),
                        Map.of());
                var invoker =
                        new ZLinkChannelHandlerInvoker(
                                new ZLinkJsonMessageSerializer(),
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                workers,
                                List.of());
                var dispatcher =
                        new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());
                var start = new CountDownLatch(1);
                var receivedList = new CopyOnWriteArrayList<Received>();
                var futures = new ArrayList<java.util.concurrent.Future<?>>();
                for (int p = 0; p < 2; p++) {
                    futures.add(
                            producers.submit(
                                    () -> {
                                        await(start);
                                        for (int i = 0; i < 40; i++) {
                                            Received rec =
                                                    singlePartSend(
                                                            encodedSend("orders", "SampleSend"),
                                                            () -> {});
                                            receivedList.add(rec);
                                            ZLinkApplicationJobQueue.Permit permit;
                                            try {
                                                permit =
                                                        queue.acquireBlocking(
                                                                ZLinkApplicationJobQueue.Origin
                                                                        .REMOTE);
                                            } catch (InterruptedException e) {
                                                rec.close();
                                                Thread.currentThread().interrupt();
                                                return;
                                            }
                                            boolean accepted =
                                                    dispatcher.dispatchClientServerRaw(
                                                            "orders", rec, permit);
                                            if (!accepted) {
                                                permit.abandonReservation();
                                            }
                                        }
                                    }));
                }
                start.countDown();
                Thread.yield();
                registry.sealClosingAdmission();
                for (var f : futures) f.get(5, TimeUnit.SECONDS);
                registry.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS);
                for (Received r : receivedList) {
                    assertTrue(ReceivedTesting.isClosed(r), "every received must be closed");
                }
                assertEquals(0, queue.snapshot().permitsInUse(), "permits after shutdown must be 0");
                assertEquals(0, queue.snapshot().reservedSupplyPermits());
                assertEquals(0, queue.snapshot().queuedApplicationJobs());
            }
        }
    }

    @Test
    void blockedHandlerDoesNotBlockAnotherRequestOnSameChannel() throws Exception {
        try (ExecutorService workers = Executors.newFixedThreadPool(2);
                var queue = newQueue(8)) {
            var options = new ZLinkDispatchOptionsRegistration();
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 2);
            registry.registerClientServer(
                    "orders",
                    Map.of(),
                    Map.of(
                            "BlockingRequest",
                            new ChannelRequestHandlerRegistration(
                                    BlockingRequestHandler.class,
                                    SamplePayload.class,
                                    SamplePayload.class,
                                    "BlockingRequest",
                                    List.of())));
            BlockingRequestHandler.queue = queue;
            BlockingRequestHandler.firstEntered = new CountDownLatch(1);
            BlockingRequestHandler.releaseFirst = new CountDownLatch(1);
            var invoker =
                    new ZLinkChannelHandlerInvoker(
                            new ZLinkJsonMessageSerializer(),
                            new ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            List.of());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());

            var firstReply = new CompletableFuture<String>();
            var secondReply = new CompletableFuture<String>();
            Received req1 =
                    singlePartRequest(
                            encodedRequest("orders", "BlockingRequest", "first", "corr-1"),
                            parts -> firstReply.complete(decodeReplyText(parts)),
                            () -> {});
            Received req2 =
                    singlePartRequest(
                            encodedRequest("orders", "BlockingRequest", "second", "corr-2"),
                            parts -> secondReply.complete(decodeReplyText(parts)),
                            () -> {});
            var p1 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", req1, p1));
            assertTrue(BlockingRequestHandler.firstEntered.await(5, TimeUnit.SECONDS));
            var p2 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw("orders", req2, p2));
            assertEquals("second", secondReply.get(5, TimeUnit.SECONDS));
            assertFalse(firstReply.isDone(), "first handler must still be blocked");
            BlockingRequestHandler.releaseFirst.countDown();
            assertEquals("first", firstReply.get(5, TimeUnit.SECONDS));
            registry.sealClosingAdmission();
            registry.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS);
            assertEquals(0, queue.snapshot().permitsInUse());
        }
    }

    @Test
    void noDataAndControlAllocateZeroReceivedAndChannelDefersDecode() throws Exception {
        JfrAllocations.runInChild(DeferredParseFixture.class);
    }

    public static final class DeferredParseFixture {
        public static void main(String[] args) throws Exception {
            var options = new ZLinkDispatchOptionsRegistration();
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            try (ExecutorService workers = Executors.newFixedThreadPool(2);
                    var queue = newQueue(64)) {
                var registry = new ZLinkChannelDispatchRegistry(workers, workers, 2);
                var handled = new CountDownLatch(SAMPLES);
                registry.registerClientServer(
                        "orders",
                        Map.of(
                                "SampleSend",
                                new ChannelSendHandlerRegistration(
                                        CountSendHandler.class,
                                        SamplePayload.class,
                                        "SampleSend",
                                        List.of())),
                        Map.of());
                CountSendHandler.latch = handled;
                var invoker =
                        new ZLinkChannelHandlerInvoker(
                                new ZLinkJsonMessageSerializer(),
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                workers,
                                List.of());
                var dispatcher =
                        new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());
                var sockets = new ZLinkChannelSocketRegistry();
                var peers = sockets.clientServerServerPeersForChannel("orders");
                var loops = new ZLinkChannelReceiveLoops(queue);
                var noDataDone = new CountDownLatch(1);
                var calls = new AtomicInteger();
                byte[] ackBytes = ZLinkClientServerServiceWire.encodeLivenessAck(1L);
                var scriptedRouter =
                        new ScriptedRouter() {
                            @Override
                            public boolean waitForReadable(Duration timeout) {
                                if (calls.get() >= 200) {
                                    loops.close();
                                    noDataDone.countDown();
                                    return false;
                                }
                                return true;
                            }

                            @Override
                            public boolean recv(Received target, ZLinkBackendRecvMode mode) {
                                int n = calls.incrementAndGet();
                                if (n <= 100) {
                                    return false; // NO_DATA
                                }
                                ContractAccess.receivedPopulateRoutedSinglePart(
                                        target,
                                        RoutingId.from("client").toBytes(),
                                        Message.from(ackBytes),
                                        0L,
                                        false,
                                        null,
                                        null);
                                return true;
                            }
                        };
                // Warmup one control recv first to avoid one-time class init noise.
                try (Received warmup = new Received()) {
                    ContractAccess.receivedPopulateRoutedSinglePart(
                            warmup,
                            RoutingId.from("client").toBytes(),
                            Message.from(ackBytes),
                            0L,
                            false,
                            null,
                            null);
                    var ranges =
                            ZLinkRecordCodec.decode(warmup.singlePartOrThrow().dataBuffer());
                    sockets.handleClientServerControl("orders", scriptedRouter, warmup, peers, ranges);
                }
                List<JfrAllocations.Event> noDataControlEvents =
                        JfrAllocations.record(
                                () -> {
                                    loops.startRequest(
                                            scriptedRouter,
                                            (received, permit) -> {
                                                int kind =
                                                        ZLinkRecordCodec.peekKind(
                                                                received.singlePartOrThrow()
                                                                        .dataBuffer());
                                                if (kind == ZLinkRecordCodec.SERVICE) {
                                                    var ranges =
                                                            ZLinkRecordCodec.decode(
                                                                    received.singlePartOrThrow()
                                                                            .dataBuffer());
                                                    sockets.handleClientServerControl(
                                                            "orders",
                                                            scriptedRouter,
                                                            received,
                                                            peers,
                                                            ranges);
                                                    return false;
                                                }
                                                return false;
                                            },
                                            error -> {
                                                throw new AssertionError(error);
                                            });
                                    noDataDone.await(5, TimeUnit.SECONDS);
                                    loops.awaitTermination();
                                });
                // Allow at most the single initial spare Received created before the loop runs.
                long receivedAllocs =
                        JfrAllocations.count(
                                noDataControlEvents, e -> e.type().equals(Received.class.getName()));
                long backendAllocs =
                        JfrAllocations.count(
                                noDataControlEvents,
                                e -> e.type().equals(ZLinkBackendReceived.class.getName()));

                // Measure CHANNEL raw enqueue on caller (receive) thread with pre-encoded frames.
                List<Received> channelRecords = new ArrayList<>(SAMPLES);
                for (int i = 0; i < SAMPLES; i++) {
                    channelRecords.add(
                            singlePartSend(encodedSend("orders", "SampleSend"), () -> {}));
                }
                var headerEvents =
                        JfrAllocations.record(
                                () -> {
                                    for (Received rec : channelRecords) {
                                        var permit =
                                                queue.acquireBlocking(
                                                        ZLinkApplicationJobQueue.Origin.REMOTE);
                                        if (!dispatcher.dispatchClientServerRaw(
                                                "orders", rec, permit)) {
                                            permit.abandonReservation();
                                        }
                                    }
                                    handled.await(5, TimeUnit.SECONDS);
                                });
                long callerDecodeAllocs =
                        JfrAllocations.count(
                                headerEvents,
                                e ->
                                        e.passesThrough(
                                                        ZLinkChannelMessageDispatcher.class
                                                                .getName(),
                                                        "dispatchClientServerRaw")
                                                && e.passesThrough(
                                                        ZLinkChannelEnvelope.class.getName(),
                                                        "decodeHeader"));
                long backendInChannel =
                        JfrAllocations.count(
                                headerEvents,
                                e -> e.type().equals(ZLinkBackendReceived.class.getName()));
                long multipartInChannel =
                        JfrAllocations.count(
                                headerEvents,
                                e -> e.type().equals(ZLinkFrameworkMultipartView.class.getName()));
                long queuedOwnershipAllocs =
                        JfrAllocations.count(
                                headerEvents, e -> e.type().endsWith("QueuedOwnership"));
                long admissionFutureAllocs =
                        JfrAllocations.count(
                                headerEvents,
                                e ->
                                        e.type().equals(CompletableFuture.class.getName())
                                                && e.passesThrough(
                                                        ZLinkChannelMessageDispatcher.class
                                                                .getName(),
                                                        "dispatchClientServerRaw"));
                System.out.printf(
                        "GREEN_COUNTS noDataControlReceivedAllocs=%d backendAllocs=%d"
                                + " callerDecodeAllocs=%d backendInChannel=%d"
                                + " multipartInChannel=%d queuedOwnershipAllocs=%d"
                                + " admissionFutureAllocs=%d%n",
                        receivedAllocs,
                        backendAllocs,
                        callerDecodeAllocs,
                        backendInChannel,
                        multipartInChannel,
                        queuedOwnershipAllocs,
                        admissionFutureAllocs);
                assertTrue(
                        receivedAllocs <= 1,
                        "NO_DATA+control must reuse spare Received (at most 1 initial spare): "
                                + receivedAllocs);
                assertEquals(0, backendAllocs);
                assertEquals(0, callerDecodeAllocs);
                assertEquals(0, backendInChannel);
                assertEquals(0, multipartInChannel);
                assertEquals(0, queuedOwnershipAllocs);
                assertEquals(0, admissionFutureAllocs);
                assertEquals(0, queue.snapshot().permitsInUse());
            }
        }
    }

    private static ZLinkApplicationJobQueue newQueue(long max) {
        return new ZLinkApplicationJobQueue(
                ZLinkApplicationJobQueueProfile.BALANCED,
                OptionalLong.of(max),
                new ZLinkApplicationJobQueue.ProcessorCandidates(2, null, null, 2));
    }

    private static Message channelFrame(byte[] head) {
        return ZLinkRecordCodec.message(
                ZLinkRecordCodec.CHANNEL,
                head.length,
                target -> target.put(head),
                0,
                target -> {});
    }

    private static Message encodedSend(String channel, String packetName) {
        return ZLinkChannelEnvelope.encodeRecord(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                channel,
                                packetName,
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from("{\"text\":\"hi\"}"))
                .getFirst();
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
                target -> target.put(head),
                body.length,
                target -> target.put(body));
    }

    private static String decodeReplyText(List<Message> parts) {
        var ranges = ZLinkRecordCodec.messages(parts);
        var record = ZLinkChannelEnvelope.decodeRecord(ranges, false);
        String json = StandardCharsets.UTF_8.decode(record.payload()).toString();
        int start = json.indexOf(":\"") + 2;
        int end = json.indexOf('"', start);
        return json.substring(start, end);
    }

    private static Received singlePartSend(Message part, Runnable onClose) {
        Received rec = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec, RoutingId.from("client").toBytes(), part, 0L, false, null, onClose);
        return rec;
    }

    private static Received singlePartRequest(
            Message part, Consumer<List<Message>> reply, Runnable onClose) {
        Received rec = new Received();
        ContractAccess.receivedPopulateRoutedSinglePart(
                rec,
                RoutingId.from("client").toBytes(),
                part,
                1L,
                true,
                (parts, flags) -> reply.accept(parts),
                onClose);
        ContractAccess.receivedSetReplyTokenOwner(rec, rec);
        return rec;
    }

    private static Handler logCollector(CopyOnWriteArrayList<String> records) {
        return new Handler() {
            @Override
            public void publish(LogRecord record) {
                records.add(record.getMessage());
            }

            @Override
            public void flush() {}

            @Override
            public void close() {}
        };
    }

    private static void assertRouteDroppedWithoutReply(
            ZLinkChannelRouteDispatcher dispatcher,
            byte[] head,
            CopyOnWriteArrayList<String> records) {
        records.clear();
        Message headPart = Message.from(head);
        Message bodyPart = Message.from("{}");
        var replyCount = new AtomicInteger();
        var closeCount = new AtomicInteger();
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.of(9L),
                        List.of(headPart, bodyPart),
                        parts -> replyCount.incrementAndGet(),
                        () -> {
                            closeCount.incrementAndGet();
                            headPart.close();
                            bodyPart.close();
                        });
        dispatcher.dispatch("routes", null, received);
        ZLinkTelemetryTestFence.awaitIdle();

        assertEquals(0, replyCount.get(), "RouteMesh uncorrelatable header must not send a reply");
        assertEquals(
                1,
                records.stream()
                        .filter(
                                msg ->
                                        msg.contains("reason=invalid_frame")
                                                && msg.contains("action=drop"))
                        .count(),
                "RouteMesh must report exactly one invalid_frame/drop event: " + records);
    }

    private static void assertDeferredDroppedWithoutReply(
            ZLinkChannelMessageDispatcher dispatcher,
            ZLinkManualDispatchExecutor workers,
            ZLinkApplicationJobQueue queue,
            byte[] head,
            CopyOnWriteArrayList<String> records)
            throws InterruptedException {
        records.clear();
        var replyCount = new AtomicInteger();
        var closeCount = new AtomicInteger();
        Received rec =
                singlePartRequest(
                        channelFrame(head),
                        parts -> replyCount.incrementAndGet(),
                        closeCount::incrementAndGet);
        var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
        assertTrue(dispatcher.dispatchClientServerRaw("orders", rec, permit));
        workers.drain();
        ZLinkTelemetryTestFence.awaitIdle();

        assertEquals(0, replyCount.get(), "uncorrelatable header must not send a reply");
        assertTrue(ReceivedTesting.isClosed(rec), "received must be closed");
        assertEquals(0, queue.snapshot().permitsInUse(), "permit must be released");
        assertEquals(
                1,
                records.stream()
                        .filter(
                                msg ->
                                        msg.contains("reason=invalid_frame")
                                                && msg.contains("action=drop"))
                        .count(),
                "must report exactly one invalid_frame/drop event: " + records);
    }

    private static void await(CountDownLatch latch) {
        try {
            if (!latch.await(5, TimeUnit.SECONDS)) {
                throw new AssertionError("timed out");
            }
        } catch (InterruptedException interrupted) {
            Thread.currentThread().interrupt();
            throw new AssertionError(interrupted);
        }
    }

    public record SamplePayload(String text) {}

    public static final class CountSendHandler implements ZLinkSendHandler<SamplePayload> {
        static CountDownLatch latch;

        @Override
        public CompletionStage<Void> handle(SamplePayload message, ZLinkMessageContext context) {
            latch.countDown();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class NoopSendHandler implements ZLinkSendHandler<SamplePayload> {
        @Override
        public CompletionStage<Void> handle(SamplePayload message, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class BlockingRequestHandler
            implements ZLinkRequestHandler<SamplePayload, SamplePayload> {
        static ZLinkApplicationJobQueue queue;
        static CountDownLatch firstEntered;
        static CountDownLatch releaseFirst;

        @Override
        public CompletionStage<SamplePayload> handle(
                SamplePayload request, ZLinkMessageContext context) {
            if ("first".equals(request.text())) {
                assertEquals(
                        0,
                        queue.snapshot().permitsInUse() - 0,
                        "permit must be released before first handler instruction");
                firstEntered.countDown();
                await(releaseFirst);
            }
            return CompletableFuture.completedFuture(request);
        }
    }

    private abstract static class ScriptedRouter implements ZLinkBackendRouterSocket {
        @Override
        public void setChannelName(String channelName) {}

        @Override
        public void setRoutingId(RoutingId routingId) {}

        @Override
        public void setConnectRoutingId(RoutingId routingId) {}

        @Override
        public void setProbe(boolean enabled) {}

        @Override
        public long maxMessageSize() {
            return 0;
        }

        @Override
        public void setMaxMessageSize(long value) {}

        @Override
        public int peerWeight() {
            return 100;
        }

        @Override
        public void setPeerWeight(int weight) {}

        @Override
        public void bind(String endpoint) {}

        @Override
        public void connect(String endpoint) {}

        @Override
        public void disconnect(String endpoint) {}

        @Override
        public void setReceiveFlowState(ReceiveFlowState state) {}

        @Override
        public CompletionStage<Void> send(RoutingId routingId, List<Message> parts) {
            return CompletableFuture.completedFuture(null);
        }

        @Override
        public void reply(RoutingId routingId, long requestSeq, List<Message> parts) {}

        @Override
        public CompletionStage<ZLinkBackendReceived> request(
                RoutingId routingId,
                List<Message> parts,
                Duration timeout,
                CompletableFuture<Void> requestAdmission) {
            return CompletableFuture.failedFuture(new UnsupportedOperationException());
        }

        @Override
        public String name() {
            return "scripted";
        }

        @Override
        public void close() {}
    }
}
