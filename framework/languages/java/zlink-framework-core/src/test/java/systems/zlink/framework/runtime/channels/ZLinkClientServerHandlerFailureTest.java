package systems.zlink.framework.runtime.channels;

import static org.junit.jupiter.api.Assertions.assertAll;
import static org.junit.jupiter.api.Assertions.assertEquals;
import static org.junit.jupiter.api.Assertions.assertTrue;

import org.junit.jupiter.api.AfterEach;
import org.junit.jupiter.api.Test;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkRequestHandler;
import systems.zlink.framework.channels.ZLinkSendHandler;
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile;
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkStringMessageSerializer;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.OptionalLong;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.CopyOnWriteArrayList;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;
import java.util.logging.Handler;
import java.util.logging.Level;
import java.util.logging.LogRecord;
import java.util.logging.Logger;

/**
 * A handler whose stage is already complete reports the same failure as one that completes later.
 * The expected values are what {@code CompletableFuture.whenComplete/thenApply/handle} produce.
 */
final class ZLinkClientServerHandlerFailureTest {
    private static final String CHANNEL = "orders";
    private static final String PACKET = "Op";
    private static final String UNENCODABLE = "unencodable";
    private static final String UNENCODABLE_ERROR = "unencodable-error";

    private static volatile Supplier<CompletionStage<?>> body;
    private static volatile RuntimeException closeFailure;

    public static final class RequestHandler
            implements ZLinkRequestHandler<String, String>, AutoCloseable {
        @Override
        @SuppressWarnings("unchecked")
        public CompletionStage<String> handle(String request, ZLinkMessageContext context) {
            return (CompletionStage<String>) body.get();
        }

        @Override
        public void close() {
            if (closeFailure != null) throw closeFailure;
        }
    }

    public static final class SendHandler implements ZLinkSendHandler<String>, AutoCloseable {
        @Override
        @SuppressWarnings("unchecked")
        public CompletionStage<Void> handle(String message, ZLinkMessageContext context) {
            return (CompletionStage<Void>) body.get();
        }

        @Override
        public void close() {
            if (closeFailure != null) throw closeFailure;
        }
    }

    /** What a caller, a peer and an operator see for one handler outcome. */
    private record Outcome(String stage, String reply, String sendReport) {}

    @AfterEach
    void reset() {
        body = null;
        closeFailure = null;
    }

    @Test
    void nestedCompletionExceptionKeepsItsLayers() throws Exception {
        body = () -> CompletableFuture.failedFuture(nested(ZLinkFrameworkErrorKind.NOT_FOUND));
        assertOutcome(
                new Outcome(
                        "CompletionException <- ZLinkFrameworkException(nested)",
                        "internal_failure|"
                                + ZLinkFrameworkException.class.getName()
                                + " [NOT_FOUND]: nested",
                        "handler_exception|ZLinkFrameworkException|nested"));
    }

    @Test
    void cancellationKeepsItsMessage() throws Exception {
        body = () -> CompletableFuture.failedFuture(new CancellationException("stop-now"));
        assertOutcome(
                new Outcome(
                        "CancellationException(stop-now)",
                        "internal_failure|stop-now",
                        "handler_exception|CancellationException|stop-now"));
    }

    @Test
    void cancelledFutureKeepsTheCancellationWhenHandlerCleanupFails() throws Exception {
        closeFailure = new IllegalStateException("close-fail");
        body =
                () -> {
                    var cancelled = new CompletableFuture<>();
                    cancelled.cancel(false);
                    return cancelled;
                };
        assertOutcome(
                new Outcome(
                        "CancellationException + [IllegalStateException(close-fail)]",
                        "internal_failure|HANDLER_EXCEPTION for packet 'Op'",
                        "handler_exception|CancellationException|"));
    }

    @Test
    void handlerFailureKeepsTheCleanupFailureSuppressed() throws Exception {
        closeFailure = new IllegalStateException("close-fail");
        body = () -> CompletableFuture.failedFuture(new IllegalArgumentException("handler-fail"));
        assertOutcome(
                new Outcome(
                        "IllegalArgumentException(handler-fail)"
                                + " + [IllegalStateException(close-fail)]",
                        "internal_failure|handler-fail",
                        "handler_exception|IllegalArgumentException|handler-fail"));
    }

    @Test
    void successfulHandlerFailsWithItsCleanupFailure() throws Exception {
        closeFailure = new IllegalStateException("close-fail");
        body = () -> CompletableFuture.completedFuture("ok");
        assertOutcome(
                new Outcome(
                        "IllegalStateException(close-fail)",
                        "internal_failure|close-fail",
                        "handler_exception|IllegalStateException|close-fail"));
    }

    @Test
    void replyEncodingFailureFailsTheRequest() throws Exception {
        body = () -> CompletableFuture.completedFuture(UNENCODABLE);
        assertEquals("IllegalStateException(encode-fail)", requestStageFailure());
        assertEquals("internal_failure|encode-fail", dispatchRequest(false));

        body = () -> CompletableFuture.completedFuture(UNENCODABLE_ERROR);
        assertEquals("AssertionError(encode-error)", requestStageFailure());
        assertEquals("internal_failure|encode-error", dispatchRequest(false));
    }

    private static CompletionException nested(ZLinkFrameworkErrorKind kind) {
        return new CompletionException(
                new CompletionException(new ZLinkFrameworkException(kind, "nested")));
    }

    /** The same outcome is required when the handler completes its stage after returning. */
    private static void assertOutcome(Outcome expected) throws Exception {
        String stage = requestStageFailure();
        String reply = dispatchRequest(false);
        String lateReply = dispatchRequest(true);
        String report = dispatchSend();
        assertAll(
                () -> assertEquals(expected.stage(), stage, "stage"),
                () -> assertEquals(expected.reply(), reply, "reply"),
                () -> assertEquals(expected.reply(), lateReply, "reply of a late completion"),
                () -> assertEquals(expected.sendReport(), report, "send report"));
    }

    private static String requestStageFailure() {
        var failure = new AtomicReference<Throwable>();
        invoker()
                .invokeRequestHandler(CHANNEL, request(), ByteBuffer.wrap(new byte[] {'x'}))
                .whenComplete((ignored, error) -> failure.set(error));
        Throwable error = failure.get();
        // Every consumer removes one CompletionException layer; the ones below it are contract.
        return describe(
                error instanceof CompletionException && error.getCause() != null
                        ? error.getCause()
                        : error);
    }

    private static String describe(Throwable error) {
        if (error == null) return "none";
        var text = new StringBuilder(error.getClass().getSimpleName());
        if (error instanceof CompletionException && error.getCause() != null) {
            text.append(" <- ").append(describe(error.getCause()));
        } else if (error.getMessage() != null) {
            text.append('(').append(error.getMessage()).append(')');
        }
        if (error.getSuppressed().length > 0) {
            text.append(" + ")
                    .append(
                            Arrays.stream(error.getSuppressed())
                                    .map(ZLinkClientServerHandlerFailureTest::describe)
                                    .toList());
        }
        return text.toString();
    }

    private static String dispatchRequest(boolean completeLate) throws Exception {
        var reply = new AtomicReference<String>();
        Supplier<CompletionStage<?>> completed = body;
        var pending = new CompletableFuture<Object>();
        if (completeLate) body = () -> pending;
        try {
            dispatch(
                    ZLinkMessageFlowLogMode.OFF,
                    received(
                            ZLinkChannelEnvelope.KIND_REQUEST,
                            parts -> {
                                var header =
                                        ZLinkChannelEnvelope.decodeRecord(
                                                        ZLinkRecordCodec.messages(parts), false)
                                                .header();
                                reply.set(header.errorCode() + "|" + header.errorMessage());
                                parts.forEach(Message::close);
                            }),
                    () -> {
                        if (completeLate) {
                            completed
                                    .get()
                                    .whenComplete(
                                            (value, error) -> {
                                                if (error == null) pending.complete(value);
                                                else pending.completeExceptionally(error);
                                            });
                        }
                    });
        } finally {
            body = completed;
        }
        return reply.get();
    }

    private static String dispatchSend() throws Exception {
        var logs = new CopyOnWriteArrayList<String>();
        Handler collector =
                new Handler() {
                    @Override
                    public void publish(LogRecord record) {
                        String message = record.getMessage();
                        if (message != null && message.contains("event_id=zlink.dispatch_error")) {
                            logs.add(message);
                        }
                    }

                    @Override
                    public void flush() {}

                    @Override
                    public void close() {}
                };
        Logger logger = Logger.getLogger(ZLinkMessageFlowTracer.class.getName());
        Level previous = logger.getLevel();
        ZLinkTelemetryTestFence.awaitIdle();
        logger.setLevel(Level.ALL);
        logger.addHandler(collector);
        try {
            dispatch(
                    ZLinkMessageFlowLogMode.NORMAL,
                    received(ZLinkChannelEnvelope.KIND_COMMAND, null),
                    () -> {});
            ZLinkTelemetryTestFence.awaitIdle();
        } finally {
            logger.removeHandler(collector);
            logger.setLevel(previous);
        }
        assertEquals(1, logs.size(), "one failure report: " + logs);
        return attribute(logs.getFirst(), "reason")
                + "|"
                + attribute(logs.getFirst(), "error_type")
                + "|"
                + attribute(logs.getFirst(), "error_message");
    }

    private static String attribute(String log, String name) {
        var matcher =
                java.util.regex.Pattern.compile("(?:^| )" + name + "=(\"[^\"]*\"|\\S*)")
                        .matcher(log);
        return matcher.find() ? matcher.group(1).replace("\"", "") : "";
    }

    private static void dispatch(
            ZLinkMessageFlowLogMode mode, Received received, Runnable afterHandler)
            throws Exception {
        var options = new ZLinkDispatchOptionsRegistration();
        options.messageFlow(mode);
        var errors =
                new ZLinkDispatchErrorReporter(
                        options, ZLinkHandlerActivator.reflection(), Runnable::run);
        var workers = new ZLinkManualDispatchExecutor();
        var registry = new ZLinkChannelDispatchRegistry(workers);
        registry.registerClientServer(
                CHANNEL,
                Map.of(
                        PACKET,
                        new ChannelSendHandlerRegistration(
                                SendHandler.class, String.class, PACKET, List.of())),
                Map.of(PACKET, request()));
        var dispatcher =
                new ZLinkChannelMessageDispatcher(
                        registry,
                        invoker(),
                        new ZLinkChannelDispatchReporter(errors, null),
                        errors.flow());
        try (var queue =
                new ZLinkApplicationJobQueue(
                        ZLinkApplicationJobQueueProfile.BALANCED,
                        OptionalLong.of(4),
                        new ZLinkApplicationJobQueue.ProcessorCandidates(1, null, null, null))) {
            var permit = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE);
            assertTrue(dispatcher.dispatchClientServerRaw(CHANNEL, received, permit));
            workers.drain();
            afterHandler.run();
            workers.drain();
            assertEquals(0, queue.snapshot().permitsInUse());
        }
    }

    private static ZLinkChannelHandlerInvoker invoker() {
        return new ZLinkChannelHandlerInvoker(
                new RejectingSerializer(),
                new ZLinkCodecRegistration(),
                ZLinkHandlerActivator.reflection(),
                Runnable::run,
                List.of());
    }

    private static ChannelRequestHandlerRegistration request() {
        return new ChannelRequestHandlerRegistration(
                RequestHandler.class, String.class, String.class, PACKET, List.of());
    }

    private static Received received(
            int kind, java.util.function.Consumer<List<Message>> replySender) {
        var parts =
                ZLinkChannelEnvelope.encode(
                        ZLinkChannelEnvelope.create(
                                kind,
                                CHANNEL,
                                PACKET,
                                ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE,
                                null,
                                Map.of(),
                                null),
                        Message.from("x".getBytes(StandardCharsets.UTF_8)));
        return ZLinkTestReceived.fromBackend(
                new ZLinkBackendReceived(
                        ZLinkBackendRequestResult.OK,
                        Optional.of(RoutingId.from("client")),
                        Optional.empty(),
                        replySender == null ? Optional.empty() : Optional.of(1L),
                        ZLinkRecordCodec.channelMessage(parts),
                        replySender,
                        () -> {}));
    }

    private static final class RejectingSerializer implements ZLinkMessageSerializer {
        private final ZLinkMessageSerializer delegate = new ZLinkStringMessageSerializer();

        @Override
        public <T> ZLinkEncodedPayload serialize(T value) {
            if (UNENCODABLE.equals(value)) throw new IllegalStateException("encode-fail");
            if (UNENCODABLE_ERROR.equals(value)) throw new AssertionError("encode-error");
            return delegate.serialize(value);
        }

        @Override
        public <T> T deserialize(ZLinkEncodedPayload payload, Class<T> type) {
            return delegate.deserialize(payload, type);
        }
    }
}
