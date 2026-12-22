/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertNotNull;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkRouteSendHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.testsupport.JfrAllocations;

import zlink.framework.channel.v1.ChannelHeaderV1;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.AbstractMap;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.concurrent.atomic.AtomicReference;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * Counts per-message steps for ClientServer send and request paths: Core part count (1 per
 * direction), custom serializer invocations, header-decode reply/drop contract (JSON {@code null}),
 * exception-path close ownership, and default JSON / server send allocations via JFR with TLAB
 * disabled.
 */
public final class ZLinkClientServerStepCountTest {
    private static final int SAMPLES = 1000;
    private static final int WARMUP = 200;
    private static final SamplePayload SAMPLE_1K = new SamplePayload("x".repeat(980), 42L);

    @Test
    void corePartCountAndSerializationCountsMatchSinglePartBudget() {
        var sendSerializer = new CountingJsonSerializer();
        var requestSerializer = new CountingJsonSerializer();
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
        registry.registerClientServer(
                "orders",
                Map.of(
                        "SampleSend",
                        new ChannelSendHandlerRegistration(
                                EchoSendHandler.class,
                                SamplePayload.class,
                                "SampleSend",
                                List.of())),
                Map.of(
                        "SampleRequest",
                        new ChannelRequestHandlerRegistration(
                                EchoRequestHandler.class,
                                SamplePayload.class,
                                SamplePayload.class,
                                "SampleRequest",
                                List.of())));
        var errors =
                new ZLinkDispatchErrorReporter(
                        new ZLinkDispatchOptionsRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());

        // One-way send: 1 Core part, 1 serialize, 1 deserialize.
        var sendEncoded =
                ZLinkPayloadEncoding.encode(
                        sendSerializer, SAMPLE_1K, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
        List<Message> sendWire =
                ZLinkRecordCodec.channelMessage(
                        ZLinkChannelEnvelope.encode(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_COMMAND,
                                        "orders",
                                        "SampleSend",
                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                        null,
                                        Map.of(),
                                        null),
                                sendEncoded.payload()));
        assertEquals(1, sendWire.size(), "ClientServer send must use 1 Core part");
        assertEquals(ZLinkRecordCodec.CHANNEL, ZLinkRecordCodec.messages(sendWire).kind());

        var sendDispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        new ZLinkChannelHandlerInvoker(
                                sendSerializer,
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                Runnable::run,
                                List.of()),
                        reporter,
                        errors.flow());
        var sendReceived =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.empty(),
                        sendWire,
                        null,
                        () -> Message.closeAll(sendWire));
        var sendRec = ZLinkTestReceived.fromBackend(sendReceived);
        sendDispatcher.dispatchClientServerRaw("orders", sendRec, null);
        workers.drain();
        assertEquals(1, sendSerializer.serializeCalls.get(), "send serialize count");
        assertEquals(1, sendSerializer.deserializeCalls.get(), "send deserialize count");

        // Request/reply: 1 Core part each way, 2 serialize, 2 deserialize.
        var reqEncoded =
                ZLinkPayloadEncoding.encode(
                        requestSerializer, SAMPLE_1K, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
        List<Message> reqWire =
                ZLinkRecordCodec.channelMessage(
                        ZLinkChannelEnvelope.encode(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_REQUEST,
                                        "orders",
                                        "SampleRequest",
                                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                        "corr-1",
                                        Map.of(),
                                        null),
                                reqEncoded.payload()));
        assertEquals(1, reqWire.size(), "ClientServer request must use 1 Core part");
        assertEquals(ZLinkRecordCodec.CHANNEL, ZLinkRecordCodec.messages(reqWire).kind());

        var replyPartCount = new AtomicInteger();
        var decodedReply = new AtomicReference<SamplePayload>();
        var reqDispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        new ZLinkChannelHandlerInvoker(
                                requestSerializer,
                                new ZLinkCodecRegistration(),
                                ZLinkHandlerActivator.reflection(),
                                Runnable::run,
                                List.of()),
                        reporter,
                        errors.flow());
        var reqReceived =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.of(1L),
                        reqWire,
                        parts -> {
                            replyPartCount.set(parts.size());
                            var record = ZLinkChannelEnvelope.decodeRecord(parts, false);
                            decodedReply.set(
                                    ZLinkMessagePayloads.deserialize(
                                            requestSerializer,
                                            record.payload(),
                                            SamplePayload.class));
                        },
                        () -> Message.closeAll(reqWire));
        var reqRec = ZLinkTestReceived.fromBackend(reqReceived);
        reqDispatcher.dispatchClientServerRaw("orders", reqRec, null);
        workers.drain();
        assertEquals(1, replyPartCount.get(), "ClientServer reply must use 1 Core part");
        assertEquals(SAMPLE_1K, decodedReply.get());
        assertEquals(2, requestSerializer.serializeCalls.get(), "request+reply serialize count");
        assertEquals(
                2, requestSerializer.deserializeCalls.get(), "request+reply deserialize count");
    }

    @Test
    void headerDecodeFailureRepliesOnlyWhenParseableWithValidCorrelationId() {
        var records = new CopyOnWriteArrayList<String>();
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previousLevel = logger.getLevel();
        Handler logHandler =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        if (record != null && record.getMessage() != null) {
                            records.add(record.getMessage());
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        logger.setLevel(Level.ALL);
        ZLinkTelemetryTestFence.awaitIdle();
        logger.addHandler(logHandler);
        try {
            var options = new ZLinkDispatchOptionsRegistration();
            options.messageFlow(ZLinkMessageFlowLogMode.NORMAL);
            var workers = new ZLinkManualDispatchExecutor();
            var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
            registry.registerClientServer("orders", Map.of(), Map.of());
            var errors =
                    new ZLinkDispatchErrorReporter(
                            options, ZLinkHandlerActivator.reflection(), Runnable::run);
            var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
            var dispatcher =
                    new ZLinkChannelMessageDispatcher(
                            registry,
                            new ZLinkChannelHandlerInvoker(
                                    new ZLinkJsonMessageSerializer(),
                                    new ZLinkCodecRegistration(),
                                    ZLinkHandlerActivator.reflection(),
                                    workers,
                                    List.of()),
                            reporter,
                            errors.flow());

            // Case A1: unparseable protobuf head -> no reply, exactly 1 invalid_frame/drop log.
            byte[] corruptHead = new byte[] {(byte) 0xFF, (byte) 0xFF};
            assertDroppedOnceWithoutReply(dispatcher, workers, corruptHead, records);

            // Case A2: parseable head with invalid correlation_id (empty, non-ASCII, NUL, >64B)
            // -> no reply, exactly 1 invalid_frame/drop log each.
            for (String badCorrelation : List.of("", "bad\u00E9corr", "a\0b", "x".repeat(65))) {
                byte[] badHead =
                        ChannelHeaderV1.ChannelHeader.newBuilder()
                                .setKindValue(0)
                                .setChannelName("orders")
                                .setMessageName("SampleRequest")
                                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                                .setCorrelationId(badCorrelation)
                                .build()
                                .toByteArray();
                assertDroppedOnceWithoutReply(dispatcher, workers, badHead, records);
            }

            // Case B: parseable head with valid correlation_id and another invalid field (kind=0)
            // -> 1-part protocol_error reply echoing correlation_id with JSON "null" body (C15).
            records.clear();
            byte[] validCorrelationInvalidKind =
                    ChannelHeaderV1.ChannelHeader.newBuilder()
                            .setKindValue(0)
                            .setChannelName("orders")
                            .setMessageName("SampleRequest")
                            .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                            .setCorrelationId("corr-valid")
                            .build()
                            .toByteArray();
            Message message =
                    ZLinkRecordCodec.message(
                            ZLinkRecordCodec.CHANNEL,
                            validCorrelationInvalidKind.length,
                            target -> target.put(validCorrelationInvalidKind),
                            0,
                            target -> {});
            var replyPartCount = new AtomicInteger();
            var replyKind = new AtomicInteger();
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
                            List.of(message),
                            parts -> {
                                replyPartCount.set(parts.size());
                                var ranges = ZLinkRecordCodec.messages(parts);
                                replyKind.set(ranges.kind());
                                var record = ZLinkChannelEnvelope.decodeRecord(ranges, false);
                                assertTrue(record.header().isError());
                                replyErrorCode.set(record.header().errorCode());
                                replyCorrelation.set(record.header().correlationId());
                                replyBody.set(
                                        StandardCharsets.UTF_8.decode(record.payload()).toString());
                            },
                            () -> {
                                closeCount.incrementAndGet();
                                message.close();
                            });
            var rawReceived = ZLinkTestReceived.fromBackend(received);
            dispatcher.dispatchClientServerRaw("orders", rawReceived, null);
            workers.drain();
            ZLinkTelemetryTestFence.awaitIdle();

            assertEquals(1, replyPartCount.get(), "valid correlation must receive 1-part reply");
            assertEquals(ZLinkRecordCodec.CHANNEL, replyKind.get());
            assertEquals("protocol_error", replyErrorCode.get());
            assertEquals("corr-valid", replyCorrelation.get());
            assertEquals("null", replyBody.get(), "error reply body must be JSON null");
            assertTrue(
                    systems.zlink.contracts.messaging.ReceivedTesting.isClosed(rawReceived),
                    "received must be closed");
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

    private static void assertDroppedOnceWithoutReply(
            ZLinkChannelMessageDispatcher dispatcher,
            ZLinkManualDispatchExecutor workers,
            byte[] head,
            CopyOnWriteArrayList<String> records) {
        records.clear();
        Message corrupt =
                ZLinkRecordCodec.message(
                        ZLinkRecordCodec.CHANNEL,
                        head.length,
                        target -> target.put(head),
                        0,
                        target -> {});
        var replyCount = new AtomicInteger();
        var closeCount = new AtomicInteger();
        var received =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        Optional.of(9L),
                        List.of(corrupt),
                        parts -> replyCount.incrementAndGet(),
                        () -> {
                            closeCount.incrementAndGet();
                            corrupt.close();
                        });
        var rawCorrupt = ZLinkTestReceived.fromBackend(received);
        dispatcher.dispatchClientServerRaw("orders", rawCorrupt, null);
        workers.drain();
        ZLinkTelemetryTestFence.awaitIdle();

        assertEquals(0, replyCount.get(), "uncorrelatable header must not send a reply");
        assertTrue(
                systems.zlink.contracts.messaging.ReceivedTesting.isClosed(rawCorrupt),
                "received must be closed");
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

    @Test
    void dispatchSendClosesReceivedWhenExceptionOccursBeforeEnqueue() {
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
        Map<String, ChannelSendHandlerRegistration> throwingCsSends = throwingLookupMap();
        Map<String, ChannelRouteSendHandlerRegistration> throwingRouteSends = throwingLookupMap();
        registry.registerClientServer("orders", throwingCsSends, Map.of());
        registry.registerRoute("route-orders", throwingRouteSends, Map.of());
        var errors =
                new ZLinkDispatchErrorReporter(
                        new ZLinkDispatchOptionsRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        new ZLinkJsonMessageSerializer(),
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var csDispatcher =
                new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());
        var routeDispatcher =
                new ZLinkChannelRouteDispatcher(
                        null, registry, invoker, reporter, errors.flow(), null, ignored -> null);
        RoutingId rid = RoutingId.from("client");

        // ClientServer send: exception in handler lookup inside dispatchSend still closes once.
        var csClosed = new AtomicInteger();
        List<Message> csWire =
                ZLinkChannelEnvelope.encodeRecord(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                "orders",
                                "SampleSend",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from("{}"));
        var csReceived =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(rid),
                        Optional.empty(),
                        Optional.empty(),
                        csWire,
                        null,
                        () -> {
                            csClosed.incrementAndGet();
                            Message.closeAll(csWire);
                        });
        var rawCs = ZLinkTestReceived.fromBackend(csReceived);
        assertTrue(csDispatcher.dispatchClientServerRaw("orders", rawCs, null));
        workers.drain();
        assertTrue(
                systems.zlink.contracts.messaging.ReceivedTesting.isClosed(rawCs),
                "ClientServer dispatchClientServerRaw must close received on lookup exception");

        // RouteMesh send: exception in handler lookup inside dispatchSend still closes once.
        var routeClosed = new AtomicInteger();
        List<Message> routeParts =
                ZLinkChannelEnvelope.encode(
                        ZLinkChannelEnvelope.create(
                                ZLinkChannelEnvelope.KIND_COMMAND,
                                "route-orders",
                                "SampleSend",
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from("{}"));
        var routeReceived =
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(rid),
                        Optional.empty(),
                        Optional.empty(),
                        routeParts,
                        null,
                        () -> {
                            routeClosed.incrementAndGet();
                            Message.closeAll(routeParts);
                        });
        org.junit.jupiter.api.Assertions.assertThrows(
                IllegalStateException.class,
                () -> routeDispatcher.dispatch("route-orders", null, routeReceived));
        assertEquals(1, routeClosed.get(), "RouteMesh dispatchSend must close received once");
    }

    private static <V> Map<String, V> throwingLookupMap() {
        return new AbstractMap<>() {
            @Override
            public V get(Object key) {
                throw new IllegalStateException("injected handler lookup failure");
            }

            @Override
            public Set<Entry<String, V>> entrySet() {
                return Set.of();
            }
        };
    }

    @Test
    void defaultJsonPathAvoidsPerMessageByteArrayAllocation() throws Exception {
        JfrAllocations.runInChild(getClass(), "default-json");
    }

    @Test
    void serverSendDispatchAvoidsMessageFromCopy() throws Exception {
        JfrAllocations.runInChild(getClass(), "server-send");
    }

    @Test
    void defaultJsonRoundTripPreservesLargeAndUnicodePayloads() {
        var json = new ZLinkJsonMessageSerializer();
        for (SamplePayload payload :
                List.of(
                        new SamplePayload("한글😀", 7L),
                        new SamplePayload("a".repeat(80 * 1024), 99L))) {
            var encoded =
                    ZLinkPayloadEncoding.encode(
                            json, payload, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
            List<Message> wire =
                    ZLinkRecordCodec.channelMessage(
                            ZLinkChannelEnvelope.encode(
                                    ZLinkChannelEnvelope.create(
                                            ZLinkChannelEnvelope.KIND_COMMAND,
                                            "orders",
                                            "SampleSend",
                                            ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                            null,
                                            Map.of(),
                                            null),
                                    encoded.payload()));
            try {
                assertEquals(1, wire.size());
                var record = ZLinkChannelEnvelope.decodeRecord(wire, false);
                assertEquals(
                        payload,
                        ZLinkMessagePayloads.deserialize(
                                json, record.payload(), SamplePayload.class));
            } finally {
                Message.closeAll(wire);
            }
        }
    }

    public static void main(String[] args) throws Exception {
        switch (args[0]) {
            case "default-json" -> measureDefaultJson();
            case "server-send" -> measureServerSend();
            default -> throw new IllegalArgumentException(args[0]);
        }
    }

    private static void measureDefaultJson() throws Exception {
        var json = new ZLinkJsonMessageSerializer();
        var header =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "orders",
                        "SampleSend",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        byte[] backing = new byte[4 + SAMPLE_1K.text().length() + 64];
        byte[] serialized =
                ZLinkMessagePayloads.message(json, SAMPLE_1K, SamplePayload.class).toByteArray();
        System.arraycopy(serialized, 0, backing, 2, serialized.length);
        ByteBuffer heapSlice = ByteBuffer.wrap(backing, 2, serialized.length);

        for (int i = 0; i < WARMUP; i++) {
            var encoded =
                    ZLinkPayloadEncoding.encode(
                            json, SAMPLE_1K, ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
            List<Message> wire =
                    ZLinkRecordCodec.channelMessage(
                            ZLinkChannelEnvelope.encode(header, encoded.payload()));
            try {
                var record = ZLinkChannelEnvelope.decodeRecord(wire, false);
                assertNotNull(
                        ZLinkMessagePayloads.deserialize(
                                json, record.payload(), SamplePayload.class));
                assertNotNull(
                        ZLinkMessagePayloads.deserialize(json, heapSlice, SamplePayload.class));
            } finally {
                Message.closeAll(wire);
            }
        }

        var events =
                JfrAllocations.record(
                        () -> {
                            for (int i = 0; i < SAMPLES; i++) {
                                var encoded =
                                        ZLinkPayloadEncoding.encode(
                                                json,
                                                SAMPLE_1K,
                                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE);
                                List<Message> wire =
                                        ZLinkRecordCodec.channelMessage(
                                                ZLinkChannelEnvelope.encode(
                                                        header, encoded.payload()));
                                try {
                                    var record = ZLinkChannelEnvelope.decodeRecord(wire, false);
                                    ZLinkMessagePayloads.deserialize(
                                            json, record.payload(), SamplePayload.class);
                                    ZLinkMessagePayloads.deserialize(
                                            json, heapSlice, SamplePayload.class);
                                } finally {
                                    Message.closeAll(wire);
                                }
                            }
                        });

        long controlRecords =
                JfrAllocations.count(
                        events,
                        event -> event.type().equals(ZLinkRecordCodec.Ranges.class.getName()));
        var byteArrayHist = new java.util.TreeMap<String, Long>();
        for (var event : events) {
            if (event.type().equals("[B")
                    && (event.passesThroughType(ZLinkJsonMessageSerializer.class.getName())
                            || event.passesThrough(
                                    "com.fasterxml.jackson.core.util.ByteArrayBuilder",
                                    "toByteArray"))) {
                String key =
                        event.frames().stream()
                                .limit(4)
                                .reduce((a, b) -> a + " <- " + b)
                                .orElse("");
                byteArrayHist.merge(key, 1L, Long::sum);
            }
        }
        long byteArrayBuilderCopies =
                JfrAllocations.count(
                        events,
                        event ->
                                event.type().equals("[B")
                                        && event.passesThrough(
                                                "com.fasterxml.jackson.core.util.ByteArrayBuilder",
                                                "toByteArray"));
        long directFrameworkByteArrays =
                JfrAllocations.count(
                        events,
                        event ->
                                event.type().equals("[B")
                                        && event.frameworkFrame()
                                                .startsWith(
                                                        ZLinkJsonMessageSerializer.class.getName()
                                                                + ".")
                                        && event.frames()
                                                .getFirst()
                                                .startsWith(
                                                        ZLinkJsonMessageSerializer.class.getName()
                                                                + "."));
        long pooledBufferAllocs =
                JfrAllocations.count(
                        events,
                        event ->
                                event.type()
                                        .equals(
                                                ZLinkJsonMessageSerializer.class.getName()
                                                        + "$PooledJsonBuffer"));
        System.out.printf(
                "defaultJson controlRecords=%d byteArrayBuilderCopies=%d"
                        + " directFrameworkByteArrays=%d pooledBufferAllocs=%d hist=%s%n",
                controlRecords,
                byteArrayBuilderCopies,
                directFrameworkByteArrays,
                pooledBufferAllocs,
                byteArrayHist);
        assertEquals(SAMPLES, controlRecords, "control: all samples ran inside JFR recording");
        assertEquals(
                0L,
                byteArrayBuilderCopies,
                "default JSON encode must not copy through ByteArrayBuilder.toByteArray()");
        assertEquals(
                0L,
                directFrameworkByteArrays,
                "default JSON encode+direct decode+heap slice decode must allocate 0 byte[]");
        assertEquals(0L, pooledBufferAllocs, "PooledJsonBuffer must be reused after warmup");
    }

    private static void measureServerSend() throws Exception {
        var json = new ZLinkJsonMessageSerializer();
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers, workers, 1);
        registry.registerClientServer(
                "orders",
                Map.of(
                        "SampleSend",
                        new ChannelSendHandlerRegistration(
                                EchoSendHandler.class,
                                SamplePayload.class,
                                "SampleSend",
                                List.of())),
                Map.of());
        registry.registerRoute(
                "route-orders",
                Map.of(
                        "SampleSend",
                        new ChannelRouteSendHandlerRegistration(
                                EchoRouteSendHandler.class,
                                SamplePayload.class,
                                "SampleSend",
                                List.of())),
                Map.of());
        var errors =
                new ZLinkDispatchErrorReporter(
                        new ZLinkDispatchOptionsRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run);
        var reporter = new ZLinkChannelDispatchReporter(errors, new ZLinkCodecRegistration());
        var invoker =
                new ZLinkChannelHandlerInvoker(
                        json,
                        new ZLinkCodecRegistration(),
                        ZLinkHandlerActivator.reflection(),
                        Runnable::run,
                        List.of());
        var csDispatcher =
                new ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow());
        var routeDispatcher =
                new ZLinkChannelRouteDispatcher(
                        null, registry, invoker, reporter, errors.flow(), null, ignored -> null);
        var csHeader =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "orders",
                        "SampleSend",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        var routeHeader =
                ZLinkChannelEnvelope.create(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        "route-orders",
                        "SampleSend",
                        ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                        null,
                        Map.of(),
                        null);
        byte[] bodyBytes =
                ZLinkMessagePayloads.message(json, SAMPLE_1K, SamplePayload.class).toByteArray();
        RoutingId rid = RoutingId.from("client");

        for (int i = 0; i < WARMUP; i++) {
            dispatchSampleSend(
                    csDispatcher, routeDispatcher, csHeader, routeHeader, bodyBytes, rid);
            workers.drain();
        }

        var csInvocations = EchoSendHandler.INVOCATIONS.get();
        var routeInvocations = EchoRouteSendHandler.INVOCATIONS.get();
        var events =
                JfrAllocations.record(
                        () -> {
                            for (int i = 0; i < SAMPLES; i++) {
                                dispatchSampleSend(
                                        csDispatcher,
                                        routeDispatcher,
                                        csHeader,
                                        routeHeader,
                                        bodyBytes,
                                        rid);
                                workers.drain();
                            }
                        });
        long messageFromCopies =
                JfrAllocations.count(
                        events,
                        event ->
                                (event.passesThrough(
                                                        ZLinkChannelMessageDispatcher.class
                                                                .getName(),
                                                        "executeClientServerRaw")
                                                || event.passesThrough(
                                                        ZLinkChannelRouteDispatcher.class.getName(),
                                                        "dispatchSend"))
                                        && event.passesThrough(Message.class.getName(), "from"));
        long dispatched =
                JfrAllocations.count(
                        events,
                        event -> event.type().equals(ZLinkRecordCodec.Ranges.class.getName()));
        System.out.printf(
                "serverSend dispatched=%d cs=%d route=%d messageFromCopies=%d%n",
                dispatched,
                EchoSendHandler.INVOCATIONS.get() - csInvocations,
                EchoRouteSendHandler.INVOCATIONS.get() - routeInvocations,
                messageFromCopies);
        assertEquals(SAMPLES, dispatched, "control: all server sends ran inside JFR recording");
        assertEquals(SAMPLES, EchoSendHandler.INVOCATIONS.get() - csInvocations);
        assertEquals(SAMPLES, EchoRouteSendHandler.INVOCATIONS.get() - routeInvocations);
        assertEquals(
                0L,
                messageFromCopies,
                "ClientServer and RouteMesh dispatchSend must not copy payload via Message.from");
    }

    private static void dispatchSampleSend(
            ZLinkChannelMessageDispatcher csDispatcher,
            ZLinkChannelRouteDispatcher routeDispatcher,
            ZLinkChannelEnvelope.Header csHeader,
            ZLinkChannelEnvelope.Header routeHeader,
            byte[] bodyBytes,
            RoutingId rid) {
        List<Message> csWire = ZLinkChannelEnvelope.encodeRecord(csHeader, Message.from(bodyBytes));
        csDispatcher.dispatchClientServerRaw(
                "orders",
                ZLinkTestReceived.fromBackend(
                        new ZLinkBackendReceived(
                                ZLinkBackendRequestResult.OK,
                                Optional.of(rid),
                                Optional.empty(),
                                Optional.empty(),
                                csWire,
                                null,
                                () -> Message.closeAll(csWire))),
                null);
        List<Message> routeParts =
                ZLinkChannelEnvelope.encode(routeHeader, Message.from(bodyBytes));
        routeDispatcher.dispatch(
                "route-orders",
                null,
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(rid),
                        Optional.empty(),
                        Optional.empty(),
                        routeParts,
                        null,
                        () -> Message.closeAll(routeParts)));
    }

    public record SamplePayload(String text, long seq) {}

    public static final class EchoSendHandler implements ZLinkSendHandler<SamplePayload> {
        static final AtomicInteger INVOCATIONS = new AtomicInteger();

        @Override
        public CompletionStage<Void> handle(SamplePayload message, ZLinkMessageContext context) {
            INVOCATIONS.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EchoRouteSendHandler implements ZLinkRouteSendHandler<SamplePayload> {
        static final AtomicInteger INVOCATIONS = new AtomicInteger();

        @Override
        public CompletionStage<Void> handle(
                SamplePayload message,
                systems.zlink.framework.channels.ZLinkRouteMessageContext context) {
            INVOCATIONS.incrementAndGet();
            return CompletableFuture.completedFuture(null);
        }
    }

    public static final class EchoRequestHandler
            implements ZLinkRequestHandler<SamplePayload, SamplePayload> {
        @Override
        public CompletionStage<SamplePayload> handle(
                SamplePayload request, ZLinkMessageContext context) {
            return CompletableFuture.completedFuture(request);
        }
    }

    private static final class CountingJsonSerializer implements ZLinkMessageSerializer {
        private final ZLinkJsonMessageSerializer delegate = new ZLinkJsonMessageSerializer();
        final AtomicInteger serializeCalls = new AtomicInteger();
        final AtomicInteger deserializeCalls = new AtomicInteger();

        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            serializeCalls.incrementAndGet();
            return delegate.serialize(value);
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            deserializeCalls.incrementAndGet();
            return delegate.deserialize(payload, type);
        }

        @Override
        public void prepare(Class<?> type) {
            delegate.prepare(type);
        }
    }
}
