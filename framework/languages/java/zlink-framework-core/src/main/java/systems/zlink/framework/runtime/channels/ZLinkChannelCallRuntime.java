package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.SendFlags;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendPublisherSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRouterSocket;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

final class ZLinkChannelCallRuntime {
    @FunctionalInterface
    interface SpotSend {
        CompletionStage<Void> send(
                String channelName,
                RoutingId targetNode,
                String targetSpot,
                long targetSpotGeneration,
                long targetNodeGeneration,
                long authorityOwnerGeneration,
                long ownerLeaseGeneration,
                List<Message> parts);
    }

    @FunctionalInterface
    interface SpotRequest {
        CompletionStage<List<Message>> request(
                String channelName,
                RoutingId targetNode,
                String targetSpot,
                long targetSpotGeneration,
                long targetNodeGeneration,
                long authorityOwnerGeneration,
                long ownerLeaseGeneration,
                List<Message> parts,
                ZLinkServiceOperationRegistry operations,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                Function<List<Message>, ?> replyDecoder,
                CompletableFuture<Void> requestAdmission);
    }

    static final String SOCKET_SUBMISSIONS = "socket submissions";

    final ZLinkMeshDrainCoordinator socketSubmissions =
            new ZLinkMeshDrainCoordinator(List.of(SOCKET_SUBMISSIONS));
    private final ZLinkMessageFlowTracer flow;
    final ZLinkServiceOperationRegistry operations;
    private final LongSupplier nanoTime;
    private final ZLinkChannelReplyDecoder replyDecoder;
    private final SpotSend spotSend;
    private final SpotRequest spotRequest;

    ZLinkChannelCallRuntime(
            ZLinkMessageFlowTracer flow,
            ZLinkChannelReplyDecoder replyDecoder,
            SpotSend spotSend,
            SpotRequest spotRequest) {
        this(flow, replyDecoder, spotSend, spotRequest, System::nanoTime);
    }

    ZLinkChannelCallRuntime(
            ZLinkMessageFlowTracer flow,
            ZLinkChannelReplyDecoder replyDecoder,
            SpotSend spotSend,
            SpotRequest spotRequest,
            LongSupplier nanoTime) {
        this(flow, replyDecoder, spotSend, spotRequest, nanoTime, new ZLinkStateLane());
    }

    ZLinkChannelCallRuntime(
            ZLinkMessageFlowTracer flow,
            ZLinkChannelReplyDecoder replyDecoder,
            SpotSend spotSend,
            SpotRequest spotRequest,
            LongSupplier nanoTime,
            ZLinkStateLane owner) {
        this.flow = flow;
        this.operations =
                new ZLinkServiceOperationRegistry(
                        owner,
                        closedFailure(),
                        () -> requestFailure(new TimeoutException("service operation timed out")),
                        nanoTime,
                        flow == null ? null : flow.telemetryHost());
        this.nanoTime = nanoTime;
        this.replyDecoder = replyDecoder;
        this.spotSend = spotSend;
        this.spotRequest = spotRequest;
    }

    boolean publish(
            ZLinkBackendPublisherSocket publisher,
            String topic,
            List<Message> parts,
            SendFlags flags) {
        if (!socketSubmissions.tryAcquire(SOCKET_SUBMISSIONS)) {
            return false;
        }
        try {
            publisher.publish(topic, parts, flags);
            return true;
        } finally {
            socketSubmissions.release(SOCKET_SUBMISSIONS);
        }
    }

    long nanoTime() {
        return nanoTime.getAsLong();
    }

    ZLinkMessageFlowTracer flow() {
        return flow;
    }

    ZLinkFlowContext.Scope enterApplicationFlow() {
        return ZLinkFlowContext.enterCurrentOrCreate(
                ZLinkFlowOrigin.APPLICATION, flow.captureEnabled());
    }

    CompletionStage<Void> submitSend(Supplier<CompletionStage<Void>> admitted, Runnable release) {
        return operations.submitSend(admitted, release);
    }

    <T> CompletableFuture<T> submit(
            Duration timeout,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        return submit(ZLinkServiceOperationIds.next(), timeout, submission, discardValue);
    }

    private <T> CompletableFuture<T> submit(
            UUID operationId,
            Duration timeout,
            Supplier<? extends CompletionStage<T>> submission,
            Consumer<? super T> discardValue) {
        try {
            return operations.submit(operationId, timeout, submission, discardValue);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    <R> CompletionStage<R> requestRoute(
            UUID id,
            ZLinkBackendRouterSocket router,
            RoutingId target,
            List<Message> requestParts,
            Duration timeout,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        operations.<ZLinkBackendReceived>submitTerminal(
                id,
                timeout,
                terminal ->
                        router.requestTo(
                                target,
                                requestParts,
                                operations.remainingTimeout(id),
                                admission,
                                terminal),
                ZLinkBackendReceived::close,
                receiver);
        return receiver;
    }

    static ZLinkServiceOperationRegistry operationOwner(
            ZLinkInternalSpotNode node, ZLinkServiceOperationRegistry fallback) {
        var owner = node.operationRegistry();
        return owner == null ? fallback : owner;
    }

    <R> CompletionStage<R> requestChannel(
            UUID id,
            ZLinkInternalSpotNode node,
            String channelName,
            MetadataFrame metadata,
            List<Message> requestParts,
            Duration timeout,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        if (operations.isClosed()) {
            receiver.rejectSubmission(closedFailure());
            return receiver;
        }
        node.requestToChannel(
                channelName,
                metadata,
                requestParts,
                timeout,
                operationOwner(node, operations),
                id,
                admission,
                receiver);
        return receiver;
    }

    <R> CompletionStage<R> requestNode(
            UUID id,
            ZLinkInternalSpotNode node,
            RoutingId target,
            MetadataFrame metadata,
            List<Message> requestParts,
            Duration timeout,
            CompletableFuture<Void> admission,
            ZLinkServiceOperationRegistry.Operation<R> receiver) {
        if (operations.isClosed()) {
            receiver.rejectSubmission(closedFailure());
            return receiver;
        }
        node.requestToNode(
                target,
                metadata,
                requestParts,
                timeout,
                operationOwner(node, operations),
                id,
                admission,
                receiver);
        return receiver;
    }

    static Throwable requestFailure(Throwable failure) {
        return ZLinkJavaDurableRequest.requestFailure(failure);
    }

    static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof java.util.concurrent.CompletionException
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    <TReply> TReply decodeReply(ZLinkBackendReceived reply, Class<TReply> replyType) {
        if (reply.result() != ZLinkBackendRequestResult.OK) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    reply.result().toFrameworkErrorKind(reply.failureCode()),
                    "channel request failed: " + reply.result(),
                    reply.failureCode());
        }
        ZLinkChannelEnvelope.Header header =
                ZLinkChannelEnvelope.tryDecodeHeader(reply.parts(), false);
        ZLinkFrameworkException errorReply = ZLinkFrameworkErrorReply.failure(header);
        if (errorReply != null) throw errorReply;
        return replyDecoder.decode(
                reply.parts(), header, replyType, "route mesh reply decode failed");
    }

    <TReply> TReply decodeClientServerReply(List<Message> parts, Class<TReply> replyType) {
        var record = ZLinkChannelEnvelope.decodeRecord(parts, false);
        var error = ZLinkFrameworkErrorReply.failure(record.header());
        if (error != null) throw error;
        return replyDecoder.decodePayload(record.payload(), replyType);
    }

    <TReply> TReply decodeClientServerReply(ZLinkBackendReceived reply, Class<TReply> replyType) {
        if (reply.result() != ZLinkBackendRequestResult.OK) {
            throw ZLinkFrameworkErrorOrigin.framework(
                    reply.result().toFrameworkErrorKind(reply.failureCode()),
                    "channel request failed: " + reply.result(),
                    reply.failureCode());
        }
        return decodeClientServerReply(reply.parts(), replyType);
    }

    <TReply> TReply decodeSpotReply(List<Message> replies, Class<TReply> replyType) {
        return replyDecoder.decode(replies, replyType, "route mesh SPOT reply decode failed");
    }

    CompletionStage<Void> sendToSpot(
            String channelName,
            RoutingId targetNode,
            String targetSpot,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> parts) {
        return spotSend.send(
                channelName,
                targetNode,
                targetSpot,
                targetSpotGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                parts);
    }

    CompletionStage<List<Message>> requestToSpot(
            String channelName,
            RoutingId targetNode,
            String targetSpot,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> parts,
            Duration timeout,
            CompletableFuture<Void> requestAdmission) {
        List<Message> ownedParts = ZLinkChannelRuntime.copyMessages(parts);
        try {
            var operation =
                    ZLinkServiceOperationRegistry.<List<Message>>prepareOperation(
                            ZLinkServiceOperationIds.next());
            operations
                    .<List<Message>>submitTerminal(
                            operation.id(),
                            timeout,
                            terminal ->
                                    requestToSpot(
                                                    channelName,
                                                    targetNode,
                                                    targetSpot,
                                                    targetSpotGeneration,
                                                    targetNodeGeneration,
                                                    authorityOwnerGeneration,
                                                    ownerLeaseGeneration,
                                                    ownedParts,
                                                    operation,
                                                    Function.identity(),
                                                    requestAdmission)
                                            .whenComplete(
                                                    (reply, failure) -> {
                                                        Message.closeAll(ownedParts);
                                                        terminal.accept(reply, failure);
                                                    }),
                            Message::closeAll,
                            operation)
                    .whenComplete(
                            (admitted, failure) -> {
                                if (failure != null || !admitted) Message.closeAll(ownedParts);
                            });
            return operation;
        } catch (RuntimeException failure) {
            Message.closeAll(ownedParts);
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<List<Message>> requestToSpot(
            String channelName,
            RoutingId targetNode,
            String targetSpot,
            long targetSpotGeneration,
            long targetNodeGeneration,
            long authorityOwnerGeneration,
            long ownerLeaseGeneration,
            List<Message> parts,
            ZLinkServiceOperationRegistry.Operation<?> operation,
            Function<List<Message>, ?> replyDecoder,
            CompletableFuture<Void> requestAdmission) {
        if (operations.isClosed()) {
            return CompletableFuture.failedFuture(closedFailure());
        }
        try {
            return spotRequest.request(
                    channelName,
                    targetNode,
                    targetSpot,
                    targetSpotGeneration,
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration,
                    parts,
                    operations,
                    operation,
                    replyDecoder,
                    requestAdmission);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    void beginClose() {
        operations.close();
    }

    private static ZLinkFrameworkException closedFailure() {
        //  Spec 32-framework-error-model — a request settled because the channel
        //  runtime is closing/closed is ShuttingDown, not a NotConfigured
        //  configuration error.
        return new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.SHUTTING_DOWN, "channel runtime is closed");
    }

    static List<Message> parts(
            String channelName,
            int kind,
            Optional<String> packetName,
            Message payload,
            String contentType) {
        return ZLinkChannelEnvelope.encode(
                ZLinkChannelEnvelope.create(
                        kind,
                        channelName,
                        packetName.orElse(""),
                        contentType,
                        null,
                        Map.of(),
                        ZLinkFlowContext.current()),
                payload);
    }

    /**
     * Shared cross-language envelope frame for SPOT route and route mesh calls: {@code [JSON
     * header, payload]} with content type, application metadata and the ambient flow pair carried
     * as header fields. A call without a packet name stays a bare single-part payload.
     */
    List<Message> registeredEnvelopeParts(
            int kind,
            String channelName,
            Optional<String> packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            Map<String, String> metadata,
            UUID operationId,
            String deadline,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names) {
        return envelopeParts(
                kind,
                channelName,
                packetName.orElse(null),
                payload,
                contentType,
                metadata,
                operationId,
                deadline,
                channelNames,
                names);
    }

    static List<Message> envelopeParts(
            int kind,
            String channelName,
            Optional<String> packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            Map<String, String> metadata) {
        return envelopeParts(
                kind, channelName, packetName.orElse(null), payload, contentType, metadata);
    }

    static List<Message> envelopeParts(
            int kind,
            String channelName,
            Optional<String> packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            Map<String, String> metadata,
            UUID operationId) {
        return envelopeParts(
                kind,
                channelName,
                packetName.orElse(null),
                payload,
                contentType,
                metadata,
                operationId);
    }

    static List<Message> envelopeParts(
            int kind,
            String channelName,
            String packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            java.util.Map<String, String> metadata) {
        return envelopeParts(
                kind,
                channelName,
                packetName,
                payload,
                contentType,
                metadata,
                kind == systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_REQUEST
                        ? ZLinkServiceOperationIds.next()
                        : null);
    }

    static List<Message> envelopeParts(
            int kind,
            String channelName,
            String packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            Map<String, String> metadata,
            UUID operationId) {
        return envelopeParts(
                kind,
                channelName,
                packetName,
                payload,
                contentType,
                metadata,
                operationId,
                null,
                null,
                null);
    }

    private static List<Message> envelopeParts(
            int kind,
            String channelName,
            String packetName,
            ZLinkFrameworkMultipartView payload,
            String contentType,
            Map<String, String> metadata,
            UUID operationId,
            String deadline,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names) {
        if (packetName == null) {
            return payload;
        }
        return systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.encode(
                systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.create(
                        kind,
                        channelName,
                        packetName,
                        contentType,
                        null,
                        metadata,
                        ZLinkFlowContext.current(),
                        operationId,
                        deadline),
                payload,
                channelNames,
                names,
                names);
    }
}
