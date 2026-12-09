/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.bench.withgrpc.client;

import systems.zlink.bench.withgrpc.shared.BenchContract;
import systems.zlink.bench.withgrpc.shared.BenchGameJson;
import systems.zlink.bench.withgrpc.shared.BenchGamePayload;
import systems.zlink.bench.withgrpc.shared.BenchMetricHeader;
import systems.zlink.bench.withgrpc.shared.BenchTypedPayload;
import systems.zlink.bench.withgrpc.shared.RawWire;
import systems.zlink.contracts.core.Context;
import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.core.Zlink;
import systems.zlink.contracts.eventing.PollEventFlags;
import systems.zlink.contracts.eventing.PollEvents;
import systems.zlink.contracts.eventing.Poller;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.messaging.RequestSubmission;
import systems.zlink.contracts.messaging.SendSubmission;
import systems.zlink.contracts.sockets.RouterSocket;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import java.nio.ByteBuffer;
import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;

/** Raw binding client: ROUTER&lt;-&gt;ROUTER with an explicit target routing ID. */
public final class RawStack implements AutoCloseable {
    private static final ZLinkServiceM6AWireCodec SERVICE_WIRE = new ZLinkServiceM6AWireCodec();

    static {
        SERVICE_WIRE.prepareChannelNames(List.of(BenchContract.CHANNEL_NAME));
    }

    private final RouterSocket router;
    private final Poller completionPoller;
    private final PollEvents events = new PollEvents(1);
    private final RoutingId peer;
    private final int runId;
    private final Duration timeout;
    private final boolean json;
    private ZLinkStateLane submitOwner;
    private ZLinkServiceOperationRegistry operations;

    private RawStack(
            RouterSocket router,
            Poller completionPoller,
            RoutingId peer,
            int runId,
            Duration timeout,
            boolean json) {
        this.router = router;
        this.completionPoller = completionPoller;
        this.peer = peer;
        this.runId = runId;
        this.timeout = timeout;
        this.json = json;
    }

    public static RawStack create(
            Context context, BenchOptions options, String selfId, String peerId, String endpoint) {
        return create(context, options, selfId, peerId, endpoint, false);
    }

    public static RawStack createJson(
            Context context, BenchOptions options, String selfId, String peerId, String endpoint) {
        return create(context, options, selfId, peerId, endpoint, true);
    }

    private static RawStack create(
            Context context,
            BenchOptions options,
            String selfId,
            String peerId,
            String endpoint,
            boolean json) {
        RoutingId peer = RoutingId.from(peerId.getBytes(StandardCharsets.US_ASCII));
        RoutingId self = RoutingId.from(selfId.getBytes(StandardCharsets.US_ASCII));
        Duration timeout = Duration.ofMillis(options.requestTimeoutMs);
        RouterSocket router = context.createRouterSocket();
        router.setRoutingId(self);
        router.options().mandatory(true);
        router.options().setConnectRoutingId(peer);
        router.connect(endpoint);
        Poller completionPoller = null;
        try {
            completionPoller = Zlink.createPoller();
            completionPoller.add(router, 0, PollEventFlags.POLLCOMPLETION);
            return new RawStack(router, completionPoller, peer, options.runId, timeout, json);
        } catch (RuntimeException | Error error) {
            if (completionPoller != null) {
                completionPoller.close();
            }
            router.close();
            throw error;
        }
    }

    public RawOperation request() {
        return new RawOperation() {
            @Override
            public RawSubmission submitRaw(int payloadSize, byte phase, long sequence) {
                var operation = router.request(peer);
                try (Message header = Message.from(requestEnvelope());
                        Message body = encodeBody(payloadSize, phase, sequence)) {
                    var submission =
                            operation.message(header).message(body).timeout(timeout).submit();
                    var admitted =
                            submission.result() == SubmitResult.BACKPRESSURED
                                    ? submission.admitted().toCompletableFuture()
                                    : java.util.concurrent.CompletableFuture.<Void>completedFuture(
                                            null);
                    return new RawSubmission(
                            submission.result(),
                            admitted,
                            submission
                                    .reply()
                                    .toCompletableFuture()
                                    .thenAccept(
                                            parts ->
                                                    validate(
                                                            parts,
                                                            runId,
                                                            phase,
                                                            payloadSize,
                                                            sequence,
                                                            json)));
                }
            }
        };
    }

    public RawOperation requestWithEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return new RawOperation() {
            @Override
            public RawSubmission submitRaw(int payloadSize, byte phase, long sequence) {
                var operation = router.request(peer);
                var body = ZLinkFrameworkMultipartView.owned(
                    RawWire.encodeBenchPayloadMessage(payloadSize, runId, phase, sequence));
                List<Message> envelope;
                try {
                    envelope = envelopeFactory.encode(kind, body);
                } catch (RuntimeException | Error failure) {
                    body.close();
                    throw failure;
                }
                try {
                    var submission = operation
                        .message(envelope.get(0))
                        .message(envelope.get(1))
                        .timeout(timeout)
                        .submit();
                    var admitted = submission.result() == SubmitResult.BACKPRESSURED
                        ? submission.admitted().toCompletableFuture()
                        : java.util.concurrent.CompletableFuture.<Void>completedFuture(
                            null);
                    return new RawSubmission(submission.result(),
                        admitted,
                        submission.reply().toCompletableFuture().thenAccept(
                            parts -> validate(parts, runId, phase, payloadSize,
                                sequence, false)));
                } finally {
                    ZLinkFrameworkMultipartView.closeAll(envelope);
                }
            }
        };
    }

    public RawOperation requestWithServiceWireEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return requestWithServiceWireEnvelope(kind, envelopeFactory, false);
    }

    public RawOperation requestWithTypedServiceWireEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return requestWithServiceWireEnvelope(kind, envelopeFactory, true);
    }

    private RawOperation requestWithServiceWireEnvelope(
            int kind, EnvelopeFactory envelopeFactory, boolean typed) {
        return new RawOperation() {
            @Override
            public RawSubmission submitRaw(int payloadSize, byte phase, long sequence) {
                var body = serviceWireBody(typed, payloadSize, phase, sequence);
                List<Message> envelope;
                try {
                    envelope = envelopeFactory.encode(kind, body);
                } catch (RuntimeException | Error failure) {
                    body.close();
                    throw failure;
                }
                long correlation = sequence + 1;
                try (Message serviceHeader = Message.from(SERVICE_WIRE.encodeChannelRequestHeader(
                            correlation, BenchContract.CHANNEL_NAME, 0));
                        Message framed = ZLinkServiceM6AWireCodec.encodeFrameworkMultipartMessage(envelope)) {
                    Consumer<List<Message>> validate = parts -> validateServiceReply(
                            parts, correlation, typed, payloadSize, phase, sequence);
                    if (operations != null) {
                        return submitOwner.awaitResult(
                                () -> submitRegisteredRequest(serviceHeader, framed, validate));
                    }
                    var submission = submitOwner == null
                            ? submitServiceRequest(serviceHeader, framed, timeout)
                            : submitOwner.awaitResult(
                                    () -> submitServiceRequest(serviceHeader, framed, timeout));
                    return requestSubmission(submission,
                            submission.reply().toCompletableFuture().thenAccept(validate));
                } finally {
                    ZLinkFrameworkMultipartView.closeAll(envelope);
                }
            }
        };
    }

    private void validateServiceReply(
            List<Message> parts, long correlation, boolean typed,
            int payloadSize, byte phase, long sequence) {
        try {
            if (parts.size() != 2) {
                throw new IllegalArgumentException("invalid service reply frame count");
            }
            var reply = SERVICE_WIRE.decodeReplyHeader(parts.getFirst().dataBuffer());
            if (reply.correlation() != correlation
                    || reply.terminalResult() != 0 || reply.failureCode() != 0) {
                throw new IllegalArgumentException("invalid service reply terminal");
            }
            try (var decoded = ZLinkServiceM6AWireCodec
                    .decodeFrameworkMultipartFrameView(parts.get(1).dataBuffer())) {
                if (decoded.size() != 2) {
                    throw new IllegalArgumentException("invalid service reply payload");
                }
                var header = ZLinkChannelEnvelope.decodeHeader(
                        decoded.getFirst().dataBuffer(), false);
                if (typed) {
                    if (header.kind() != ZLinkChannelEnvelope.KIND_RESPONSE
                            || !BenchContract.CHANNEL_NAME.equals(header.channelName())
                            || !"BenchPayload".equals(header.messageName())
                            || !BenchTypedPayload.CONTENT_TYPE.equals(header.contentType())) {
                        throw new IllegalArgumentException("invalid typed reply envelope");
                    }
                    var payload = BenchTypedPayload.decode(decoded.getLast().dataBuffer());
                    validateStamp(ByteBuffer.wrap(payload.body()),
                            runId, phase, payloadSize, sequence);
                } else {
                    validateBody(decoded.getLast().dataBuffer(),
                            runId, phase, payloadSize, sequence, false);
                }
            }
        } finally {
            ZLinkFrameworkMultipartView.closeAll(parts);
        }
    }

    private RequestSubmission submitServiceRequest(
            Message serviceHeader, Message framed, Duration remaining) {
        return router.request(peer).message(serviceHeader).message(framed).timeout(remaining).submit();
    }

    private RawSubmission submitRegisteredRequest(
            Message serviceHeader, Message framed, Consumer<List<Message>> validate) {
        var operation = operations.<List<Message>>registerOnOwner(timeout);
        var completion = operation.thenAccept(validate);
        try {
            Duration remaining = operations.remainingTimeout(operation.id());
            if (remaining.isZero()) {
                throw new IllegalStateException(
                        "request deadline expired before binding submission",
                        new TimeoutException("service operation timed out"));
            }
            var submission = submitServiceRequest(serviceHeader, framed, remaining);
            submission.reply().whenComplete((parts, failure) -> {
                if (failure != null) {
                    operations.completeExceptionally(operation.id(), failure);
                } else if (!operations.complete(operation.id(), parts)) {
                    ZLinkFrameworkMultipartView.closeAll(parts);
                }
            });
            return requestSubmission(submission, completion);
        } catch (RuntimeException | Error failure) {
            operations.discard(operation.id());
            throw failure;
        }
    }

    private static RawSubmission requestSubmission(
            RequestSubmission submission, CompletableFuture<Void> completion) {
        var admitted = submission.result() == SubmitResult.BACKPRESSURED
                ? submission.admitted().toCompletableFuture()
                : CompletableFuture.<Void>completedFuture(null);
        return new RawSubmission(submission.result(), admitted, completion);
    }

    public RawSendOperation send() {
        return new RawSendOperation();
    }

    public RawSendOperation sendWithEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return new FrameworkEnvelopeSendOperation(kind, envelopeFactory);
    }

    public RawSendOperation sendWithServiceWireEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return new ServiceWireEnvelopeSendOperation(kind, envelopeFactory, false);
    }

    public RawSendOperation sendWithTypedServiceWireEnvelope(int kind, EnvelopeFactory envelopeFactory) {
        return new ServiceWireEnvelopeSendOperation(kind, envelopeFactory, true);
    }

    @FunctionalInterface
    public interface EnvelopeFactory {
        List<Message> encode(int kind, ZLinkFrameworkMultipartView body);
    }

    /** A send payload prepared by a logical stream before it enters the socket gate. */
    public static final class PreparedSend implements AutoCloseable {
        private final List<Message> submitParts;

        private PreparedSend(Message header, Message body) {
            this(List.of(header, body));
        }

        private PreparedSend(List<Message> submitParts) {
            this.submitParts = submitParts;
        }

        @Override
        public void close() {
            ZLinkFrameworkMultipartView.closeAll(submitParts);
        }
    }

    public class RawSendOperation extends RawOperation {
        public PreparedSend prepareRaw(int payloadSize, byte phase, long sequence) {
            Message header = Message.from(requestEnvelope());
            try {
                Message body = encodeBody(payloadSize, phase, sequence);
                return new PreparedSend(header, body);
            } catch (RuntimeException | Error failure) {
                header.close();
                throw failure;
            }
        }

        /** Submits prepared messages and closes them after the binding snapshots them. */
        public RawSubmission submitRaw(PreparedSend prepared) {
            try {
                if (operations != null) {
                    return submitOwner.awaitResult(() -> submitRegisteredSend(prepared));
                }
                var submission = submitOwner == null
                        ? submitPreparedSend(prepared)
                        : submitOwner.awaitResult(() -> submitPreparedSend(prepared));
                var admitted =
                        submission.result() == SubmitResult.BACKPRESSURED
                                ? submission.admitted().toCompletableFuture()
                                : java.util.concurrent.CompletableFuture.<Void>completedFuture(
                                        null);
                return new RawSubmission(
                        submission.result(),
                        admitted,
                        submission.result() == SubmitResult.OK
                                ? java.util.concurrent.CompletableFuture.completedFuture(null)
                                : admitted);
            } finally {
                prepared.close();
            }
        }

        @Override
        public RawSubmission submitRaw(int payloadSize, byte phase, long sequence) {
            return submitRaw(prepareRaw(payloadSize, phase, sequence));
        }
    }

    private RawSubmission submitRegisteredSend(PreparedSend prepared) {
        var submission = submitPreparedSend(prepared);
        var admitted = submission.result() == SubmitResult.BACKPRESSURED
                ? operations.submitSend(submission::admitted).toCompletableFuture()
                : CompletableFuture.<Void>completedFuture(null);
        return new RawSubmission(submission.result(), admitted, admitted);
    }

    private SendSubmission submitPreparedSend(PreparedSend prepared) {
        var send = router.send(peer).message(prepared.submitParts.getFirst());
        for (int index = 1; index < prepared.submitParts.size(); index++) {
            send = send.message(prepared.submitParts.get(index));
        }
        return send.submit();
    }

    void enableOwnerSubmit(boolean registerOperations) {
        submitOwner = new ZLinkStateLane();
        if (registerOperations) {
            operations = new ZLinkServiceOperationRegistry(
                    submitOwner, new IllegalStateException("benchmark client closed"));
        }
    }

    private final class FrameworkEnvelopeSendOperation extends RawSendOperation {
        private final int kind;
        private final EnvelopeFactory envelopeFactory;

        private FrameworkEnvelopeSendOperation(int kind, EnvelopeFactory envelopeFactory) {
            this.kind = kind;
            this.envelopeFactory = envelopeFactory;
        }

        @Override
        public PreparedSend prepareRaw(int payloadSize, byte phase, long sequence) {
            var body = ZLinkFrameworkMultipartView.owned(
                    RawWire.encodeBenchPayloadMessage(payloadSize, runId, phase, sequence));
            List<Message> parts;
            try {
                parts = envelopeFactory.encode(kind, body);
            } catch (RuntimeException | Error failure) {
                body.close();
                throw failure;
            }
            return new PreparedSend(parts);
        }
    }

    private final class ServiceWireEnvelopeSendOperation extends RawSendOperation {
        private final int kind;
        private final EnvelopeFactory envelopeFactory;

        private final boolean typed;

        private ServiceWireEnvelopeSendOperation(int kind, EnvelopeFactory envelopeFactory, boolean typed) {
            this.kind = kind;
            this.envelopeFactory = envelopeFactory;
            this.typed = typed;
        }

        @Override
        public PreparedSend prepareRaw(int payloadSize, byte phase, long sequence) {
            var body = serviceWireBody(typed, payloadSize, phase, sequence);
            List<Message> envelope;
            try {
                envelope = envelopeFactory.encode(kind, body);
            } catch (RuntimeException | Error failure) {
                body.close();
                throw failure;
            }
            try {
                Message serviceHeader = Message.from(SERVICE_WIRE.encodeChannelSendHeader(
                        BenchContract.CHANNEL_NAME, 0));
                try {
                    return new PreparedSend(serviceHeader,
                            ZLinkServiceM6AWireCodec.encodeFrameworkMultipartMessage(envelope));
                } catch (RuntimeException | Error failure) {
                    serviceHeader.close();
                    throw failure;
                }
            } finally {
                ZLinkFrameworkMultipartView.closeAll(envelope);
            }
        }
    }

    private ZLinkFrameworkMultipartView serviceWireBody(
            boolean typed, int payloadSize, byte phase, long sequence) {
        return typed
                ? new BenchTypedPayload(BenchMetricHeader.createPayload(payloadSize, runId, phase, sequence)).encode()
                : ZLinkFrameworkMultipartView.owned(
                        RawWire.encodeBenchPayloadMessage(payloadSize, runId, phase, sequence));
    }

    /** Raw operations expose admission separately from request completion. */
    public abstract class RawOperation implements BenchOperation {
        public abstract RawSubmission submitRaw(int payloadSize, byte phase, long sequence);

        boolean usesCompletionDispatcher() {
            return operations != null;
        }

        /** Runs one pass of this socket's single-owner completion poller. */
        public void pollCompletions(Duration timeout) throws InterruptedException {
            completionPoller.wait(events, timeout);
        }

        /**
         * Drives this socket's completion poller: one non-blocking pass, then waits for the rest.
         */
        @Override
        public boolean await(
                java.util.concurrent.CompletableFuture<Void> completion, Duration timeout)
                throws InterruptedException, ExecutionException {
            long deadline = BenchMetricHeader.nowNs() + timeout.toNanos();
            completionPoller.wait(events, Duration.ZERO);
            while (!completion.isDone()) {
                long remaining = deadline - BenchMetricHeader.nowNs();
                if (remaining <= 0L) {
                    return false;
                }
                completionPoller.wait(events, Duration.ofNanos(remaining));
            }
            completion.get();
            return true;
        }

        @Override
        public final java.util.concurrent.CompletableFuture<Void> invoke(
                int payloadSize, byte phase, long sequence) {
            return submitRaw(payloadSize, phase, sequence).completion();
        }
    }

    /** Initial result, conditional admission wait, and independent completion. */
    public record RawSubmission(
            SubmitResult result,
            java.util.concurrent.CompletableFuture<Void> admitted,
            java.util.concurrent.CompletableFuture<Void> completion) {}

    private byte[] requestEnvelope() {
        return json ? RawWire.JSON_REQUEST_ENVELOPE : RawWire.REQUEST_ENVELOPE;
    }

    private Message encodeBody(int payloadSize, byte phase, long sequence) {
        if (!json) {
            return RawWire.encodeBenchPayloadMessage(payloadSize, runId, phase, sequence);
        }
        BenchGamePayload payload =
                BenchGamePayload.create(
                        payloadSize, runId, phase, sequence, BenchGamePayload.timestampNow());
        return Message.from(BenchGameJson.encode(payload));
    }

    private static void validate(
            List<Message> parts,
            int runId,
            byte phase,
            int payloadSize,
            long sequence,
            boolean json) {
        try {
            if (parts.isEmpty()) {
                throw new IllegalStateException("raw request returned no reply parts");
            }
            validateBody(parts.getLast().dataBuffer(), runId, phase, payloadSize, sequence, json);
        } finally {
            ZLinkFrameworkMultipartView.closeAll(parts);
        }
    }

    private static void validateBody(
            ByteBuffer body, int runId, byte phase, int payloadSize, long sequence, boolean json) {
        if (json) {
            byte[] bytes = new byte[body.remaining()];
            body.get(bytes);
            BenchGamePayload decoded = BenchGameJson.decode(bytes);
            if (decoded.run() != runId
                    || decoded.phase() != phase
                    || decoded.seq() != sequence) {
                throw new IllegalStateException("raw JSON reply stamp mismatch");
            }
            return;
        }
        validateStamp(RawWire.decodeBenchPayloadBody(body), runId, phase, payloadSize, sequence);
    }

    private static void validateStamp(
            ByteBuffer body, int runId, byte phase, int payloadSize, long sequence) {
        BenchMetricHeader.Decoded decoded = BenchMetricHeader.decode(body);
        if (!BenchMetricHeader.isExpected(decoded, runId, phase, payloadSize, sequence)) {
            throw new IllegalStateException("raw reply header mismatch");
        }
    }

    @Override
    public void close() {
        if (operations != null) operations.close();
        if (submitOwner != null) submitOwner.closeAsync().toCompletableFuture().join();
        completionPoller.close();
        router.close();
    }
}
