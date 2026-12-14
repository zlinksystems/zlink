package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;

import zlink.framework.service.v1.ServiceWireV1.MetadataFrame;

import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeoutException;
import java.util.concurrent.atomic.AtomicBoolean;

final class RouteSendCall
        implements ZLinkSendCall,
                java.util.function.BiFunction<
                        ZLinkInternalSpotNode, Duration, CompletionStage<Void>>,
                java.util.function.Consumer<Throwable>,
                Runnable {
    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private ZLinkChannelSocketRegistry sockets;
    private final RoutingId target;
    final ZLinkFrameworkMultipartView payload;
    private final String packetName;
    private final String contentType;
    private final ZLinkApplicationMetadata metadata;

    RouteSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                sockets,
                target,
                payload,
                packetName,
                contentType,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private RouteSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.sockets = sockets;
        this.target = target;
        this.payload = payload;
        this.packetName = packetName;
        this.contentType = contentType;
        this.metadata = metadata;
    }

    RouteSendCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                sockets,
                target,
                payload,
                packetName,
                contentType,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        sockets = live.sockets;
    }

    @Override
    public ZLinkSendCall metadata(String key, String value) {
        return new RouteSendCall(
                runtime,
                channelName,
                sockets,
                target,
                payload,
                packetName,
                contentType,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkSendCall metadata(Map<String, String> values) {
        return new RouteSendCall(
                runtime,
                channelName,
                sockets,
                target,
                payload,
                packetName,
                contentType,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values),
                submitGate,
                host);
    }

    @Override
    public CompletionStage<Void> submit() {
        CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null) {
            return duplicate;
        }
        try (var flowScope = runtime.enterApplicationFlow()) {
            return sockets.submitToNode(
                    channelName, null, null, (router, timeout) -> submitRouter(router), this, this);
        }
    }

    private CompletionStage<Void> submitRouter(ZLinkBackendRouterSocket router) {
        if (metadata != null) {
            throw new UnsupportedOperationException("send metadata is not available");
        }
        traceSent();
        List<Message> parts =
                ZLinkChannelCallRuntime.envelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_COMMAND,
                        "",
                        packetName,
                        payload,
                        contentType,
                        Map.of());
        try {
            return ZLinkOneWayCalls.adaptOneWay(
                    ZLinkOneWayCalls.closeAfterAdmission(router.send(target, parts), parts));
        } catch (RuntimeException | Error failure) {
            ZLinkFrameworkMultipartView.closeAll(parts);
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public void accept(Throwable failure) {
        payload.close();
    }

    @Override
    public CompletionStage<Void> apply(ZLinkInternalSpotNode node, Duration timeout) {
        ZLinkApplicationMetadata metadata =
                this.metadata == null ? ZLinkApplicationMetadata.empty() : this.metadata;
        traceSent();
        boolean local = node.routingId().equals(target);
        List<Message> sendParts =
                ZLinkChannelCallRuntime.envelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_COMMAND,
                        "",
                        packetName,
                        payload,
                        contentType,
                        local ? metadata.values() : Map.of());
        try {
            if (local) {
                return ZLinkOneWayCalls.closeAfterAdmission(
                                submitLocal(
                                        node,
                                        target,
                                        MetadataFrame.getDefaultInstance(),
                                        sendParts),
                                sendParts)
                        .thenCompose(ZLinkOneWayCalls::oneWayStatus);
            }
            Optional<Integer> classified = node.classifyNodeSendTarget(target);
            if (classified.isPresent()) {
                ZLinkFrameworkMultipartView.closeAll(sendParts);
                return ZLinkOneWayCalls.oneWayStatus(classified.orElseThrow());
            }
            CompletionStage<Void> submission = node.sendToNode(target, metadata.frame(), sendParts);
            return ZLinkOneWayCalls.adaptOneWay(
                    ZLinkOneWayCalls.closeAfterAdmission(submission, sendParts));
        } catch (RuntimeException | Error failure) {
            ZLinkFrameworkMultipartView.closeAll(sendParts);
            return CompletableFuture.failedFuture(failure);
        }
    }

    private void traceSent() {
        ZLinkMessageFlowTracer.TracePoint sent = runtime.flow().begin(ZLinkMessageFlowOutcome.SENT);
        if (sent != null) {
            sent.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.SENT,
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            ZLinkDispatchMessageKind.SEND,
                            packetName,
                            null,
                            null,
                            null,
                            target.toString(),
                            null,
                            null,
                            null));
        }
    }

    private static CompletionStage<Integer> submitLocal(
            ZLinkInternalSpotNode node,
            RoutingId target,
            MetadataFrame metadata,
            List<Message> parts) {
        return node.submitLocalNodeSend(target, metadata, parts)
                .orElseGet(
                        () ->
                                CompletableFuture.completedFuture(
                                        ZLinkOneWayCalls.ROUTE_NOT_CONNECTED));
    }
}

final class RouteRequestCall implements ZLinkRequestCall, Runnable {
    private CompletableFuture<Void> requestAdmission;

    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private ZLinkChannelSocketRegistry sockets;
    private final Duration defaultTimeout;
    private final RoutingId target;
    final ZLinkFrameworkMultipartView payload;
    private final Optional<String> packetName;
    private final Duration timeout;
    private final String contentType;
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private final ZLinkApplicationMetadata metadata;

    RouteRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private RouteRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.sockets = sockets;
        this.defaultTimeout = defaultTimeout;
        this.target = target;
        this.payload = payload;
        this.packetName = packetName;
        this.timeout = timeout;
        this.contentType = contentType;
        this.channelNames = channelNames;
        this.names = names;
        this.metadata = metadata;
    }

    public ZLinkRequestCall packetName(String name) {
        return new RouteRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                Optional.of(name),
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                submitGate,
                host);
    }

    RouteRequestCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            RoutingId target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        sockets = live.sockets;
    }

    @Override
    public ZLinkRequestCall metadata(String key, String value) {
        return new RouteRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkRequestCall metadata(Map<String, String> values) {
        return new RouteRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values),
                submitGate,
                host);
    }

    @Override
    public ZLinkRequestCall timeout(Duration value) {
        Objects.requireNonNull(value, "timeout");
        return new RouteRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                target,
                payload,
                packetName,
                value,
                contentType,
                channelNames,
                names,
                metadata,
                submitGate,
                host);
    }

    @Override
    public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
        CompletionStage<TReply> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null)
            return ZLinkRequestStages.observe(
                    duplicate, ZLinkCompletionBridge.newCancellationFuture());
        requestAdmission = ZLinkCompletionBridge.newCancellationFuture();
        return ZLinkRequestStages.observe(submitReply(replyType), requestAdmission);
    }

    private <TReply> CompletionStage<TReply> submitReply(Class<TReply> replyType) {

        ZLinkRequestMetrics.Series metric =
                ZLinkRequestMetrics.node(sockets.requestMetricMeshName(channelName));
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? runtime.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        try (var flowScope = runtime.enterApplicationFlow()) {
            return ZLinkSerialExecutionQueue.manageCurrent(
                    sockets.submitToNode(
                            channelName,
                            timeout,
                            defaultTimeout,
                            (router, effectiveTimeout) ->
                                    submitRouter(
                                            router, effectiveTimeout, replyType, metric, started),
                            (node, effectiveTimeout) ->
                                    submitNode(node, effectiveTimeout, replyType, metric, started),
                            failure -> {
                                payload.close();
                                this.<TReply>requestResult(replyType, metric, started)
                                        .rejectSubmission(failure);
                            }));
        }
    }

    private <TReply> CompletionStage<TReply> submitRouter(
            ZLinkBackendRouterSocket router,
            Duration timeout,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started) {
        if (metadata != null) {
            throw new UnsupportedOperationException("request metadata is not available");
        }
        var operationId = ZLinkServiceOperationIds.next();
        List<Message> requestParts = requestParts(operationId, Map.of());
        var result = requestResult(replyType, metric, started, operationId, requestParts);
        try {
            runtime.requestRoute(
                    operationId, router, target, requestParts, timeout, requestAdmission, result);
        } catch (RuntimeException | Error failure) {
            result.rejectSubmission(failure);
        }
        return result;
    }

    private <TReply> CompletionStage<TReply> submitNode(
            ZLinkInternalSpotNode node,
            Duration timeout,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started) {
        ZLinkApplicationMetadata metadata =
                this.metadata == null ? ZLinkApplicationMetadata.empty() : this.metadata;
        var operationId = ZLinkServiceOperationIds.next();
        List<Message> requestParts = requestParts(operationId, Map.of());
        var result = requestResult(replyType, metric, started, operationId, requestParts);
        try {
            runtime.requestNode(
                    operationId,
                    node,
                    target,
                    metadata.frame(),
                    requestParts,
                    timeout,
                    requestAdmission,
                    result);
        } catch (RuntimeException | Error error) {
            result.rejectSubmission(error);
        }
        return result;
    }

    private <TReply> ZLinkServiceOperationRegistry.Operation<TReply> requestResult(
            Class<TReply> replyType, ZLinkRequestMetrics.Series metric, long started) {
        return requestResult(replyType, metric, started, ZLinkServiceOperationIds.next(), null);
    }

    private <TReply> ZLinkServiceOperationRegistry.Operation<TReply> requestResult(
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started,
            java.util.UUID id,
            List<Message> requestParts) {
        return ZLinkServiceOperationRegistry.<ZLinkBackendReceived, TReply>prepareOperation(
                id,
                reply -> runtime.decodeReply(reply, replyType),
                null,
                ZLinkChannelCallRuntime::requestFailure,
                (result, error) -> {
                    if (requestParts != null) ZLinkFrameworkMultipartView.closeAll(requestParts);
                    completeMetric(metric, started, error);
                    ZLinkMessageFlowTracer.TerminalTracePoint terminal =
                            runtime.flow().beginRequestTerminal(error, result);
                    if (terminal != null) {
                        terminal.trace(
                                new ZLinkMessageFlowEvent(
                                        ZLinkMessageFlowOutcome.REPLY_RECEIVED,
                                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                                        ZLinkDispatchMessageKind.REQUEST,
                                        packetName.orElse(null),
                                        channelName,
                                        null,
                                        null,
                                        target.toString(),
                                        null,
                                        null,
                                        null));
                    }
                });
    }

    private void completeMetric(
            ZLinkRequestMetrics.Series metric, long started, Throwable failure) {
        ZLinkRequestMetrics.complete(
                metric,
                started == ZLinkRequestMetrics.NO_START
                        ? -1L
                        : ZLinkRequestMetrics.elapsed(started, runtime.nanoTime()),
                failure);
    }

    private List<Message> requestParts(java.util.UUID operationId, Map<String, String> metadata) {
        List<Message> requestParts =
                runtime.registeredEnvelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata,
                        operationId,
                        channelNames,
                        names);
        ZLinkMessageFlowTracer.TracePoint sent = runtime.flow().begin(ZLinkMessageFlowOutcome.SENT);
        if (sent != null) {
            sent.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.SENT,
                            ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                            ZLinkDispatchMessageKind.REQUEST,
                            packetName.orElse(null),
                            channelName,
                            null,
                            null,
                            target.toString(),
                            null,
                            null,
                            null));
        }
        return requestParts;
    }

    @Override
    public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
        return systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectYield("MeshNode request");
    }
}

final class ChannelSendCall
        implements ZLinkSendCall,
                java.util.function.BiFunction<
                        ZLinkInternalSpotNode, Duration, CompletionStage<Void>>,
                java.util.function.Consumer<Throwable>,
                Runnable {
    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private ZLinkChannelSocketRegistry sockets;
    final ZLinkFrameworkMultipartView payload;
    private final String packetName;
    private final String contentType;
    private final ZLinkApplicationMetadata metadata;

    ChannelSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName) {
        this(
                runtime,
                channelName,
                sockets,
                payload,
                packetName,
                ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE,
                null);
    }

    ChannelSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                sockets,
                payload,
                packetName,
                contentType,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private ChannelSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.sockets = sockets;
        this.payload = payload;
        this.packetName = packetName;
        this.contentType = contentType;
        this.metadata = metadata;
    }

    ChannelSendCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                sockets,
                payload,
                packetName,
                contentType,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        sockets = live.sockets;
    }

    @Override
    public ZLinkSendCall metadata(String key, String value) {
        return new ChannelSendCall(
                runtime,
                channelName,
                sockets,
                payload,
                packetName,
                contentType,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkSendCall metadata(Map<String, String> values) {
        return new ChannelSendCall(
                runtime,
                channelName,
                sockets,
                payload,
                packetName,
                contentType,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values),
                submitGate,
                host);
    }

    @Override
    public CompletionStage<Void> submit() {
        CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null) {
            return duplicate;
        }
        try (var flowScope = runtime.enterApplicationFlow()) {
            return ZLinkOneWayCalls.adaptOneWay(
                    sockets.submitToChannel(
                            channelName,
                            null,
                            null,
                            (client, remaining) -> submitClient(client),
                            this,
                            this));
        }
    }

    private CompletionStage<Void> submitClient(ZLinkBackendDealerSocket client) {
        ZLinkMessageFlowTracer.TracePoint sent = runtime.flow().begin(ZLinkMessageFlowOutcome.SENT);
        if (sent != null) {
            sent.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.SENT,
                            ZLinkDispatchErrorSurface.CHANNEL,
                            ZLinkDispatchMessageKind.SEND,
                            packetName,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null,
                            null));
        }
        List<Message> parts =
                ZLinkChannelCallRuntime.envelopeParts(
                        ZLinkChannelEnvelope.KIND_COMMAND,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata == null ? Map.of() : metadata.values());
        try {
            return ZLinkOneWayCalls.closeAfterAdmission(client.send(parts), parts);
        } catch (RuntimeException | Error failure) {
            ZLinkFrameworkMultipartView.closeAll(parts);
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public void accept(Throwable failure) {
        payload.close();
    }

    @Override
    public CompletionStage<Void> apply(ZLinkInternalSpotNode node, Duration timeout) {
        ZLinkApplicationMetadata metadata =
                this.metadata == null ? ZLinkApplicationMetadata.empty() : this.metadata;
        List<Message> parts =
                ZLinkChannelCallRuntime.envelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_COMMAND,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata.values());
        try {
            return ZLinkOneWayCalls.closeAfterAdmission(
                    node.sendToChannel(channelName, MetadataFrame.getDefaultInstance(), parts),
                    parts);
        } catch (RuntimeException | Error failure) {
            ZLinkFrameworkMultipartView.closeAll(parts);
            return CompletableFuture.failedFuture(failure);
        }
    }
}

final class ChannelRequestCall implements ZLinkRequestCall, Runnable {
    private CompletableFuture<Void> requestAdmission;

    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private ZLinkChannelSocketRegistry sockets;
    private final Duration defaultTimeout;
    final ZLinkFrameworkMultipartView payload;
    private final Optional<String> packetName;
    private final Duration timeout;
    private final String contentType;
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private final ZLinkApplicationMetadata metadata;

    ChannelRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private ChannelRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.sockets = sockets;
        this.defaultTimeout = defaultTimeout;
        this.payload = payload;
        this.packetName = packetName;
        this.timeout = timeout;
        this.contentType = contentType;
        this.channelNames = channelNames;
        this.names = names;
        this.metadata = metadata;
    }

    public ZLinkRequestCall packetName(String name) {
        return new ChannelRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                Optional.of(name),
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                submitGate,
                host);
    }

    ChannelRequestCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        sockets = live.sockets;
    }

    @Override
    public ZLinkRequestCall metadata(String key, String value) {
        return new ChannelRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkRequestCall metadata(Map<String, String> values) {
        return new ChannelRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                packetName,
                timeout,
                contentType,
                channelNames,
                names,
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values),
                submitGate,
                host);
    }

    @Override
    public ZLinkRequestCall timeout(Duration value) {
        java.util.Objects.requireNonNull(value, "timeout");
        return new ChannelRequestCall(
                runtime,
                channelName,
                sockets,
                defaultTimeout,
                payload,
                packetName,
                value,
                contentType,
                channelNames,
                names,
                metadata,
                submitGate,
                host);
    }

    @Override
    public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
        CompletionStage<TReply> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null)
            return ZLinkRequestStages.observe(
                    duplicate, ZLinkCompletionBridge.newCancellationFuture());
        requestAdmission = ZLinkCompletionBridge.newCancellationFuture();
        return ZLinkRequestStages.observe(submitReply(replyType), requestAdmission);
    }

    private <TReply> CompletionStage<TReply> submitReply(Class<TReply> replyType) {

        ZLinkRequestMetrics.Series metric =
                ZLinkRequestMetrics.channel(sockets.requestMetricMeshName(channelName));
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? runtime.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        try (var flowScope = runtime.enterApplicationFlow()) {
            return ZLinkSerialExecutionQueue.manageCurrent(
                    sockets.submitToChannel(
                            channelName,
                            timeout,
                            defaultTimeout,
                            (client, remaining) ->
                                    submitClient(client, remaining, replyType, metric, started),
                            (node, effectiveTimeout) ->
                                    submitMesh(node, effectiveTimeout, replyType, metric, started),
                            failure -> {
                                payload.close();
                                this.<TReply>requestResult(
                                                replyType,
                                                ZLinkDispatchErrorSurface.CHANNEL,
                                                metric,
                                                started)
                                        .rejectSubmission(failure);
                            }));
        }
    }

    private <TReply> CompletionStage<TReply> submitClient(
            ZLinkBackendDealerSocket target,
            Duration timeout,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started) {
        var operationId = ZLinkServiceOperationIds.next();
        String reqPacket = packetName.orElse(null);
        List<Message> requestParts =
                runtime.registeredEnvelopeParts(
                        ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata == null ? Map.of() : metadata.values(),
                        operationId,
                        channelNames,
                        names);
        var result =
                requestResult(
                        replyType,
                        ZLinkDispatchErrorSurface.CHANNEL,
                        metric,
                        started,
                        operationId,
                        requestParts);
        try {
            Duration remaining = timeout;
            if (remaining.isZero() || remaining.isNegative()) {
                throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                        "channel request deadline expired during ready wait",
                        new TimeoutException("channel request deadline expired"));
            }
            ZLinkMessageFlowTracer.TracePoint sent =
                    runtime.flow().begin(ZLinkMessageFlowOutcome.SENT);
            if (sent != null) {
                sent.trace(
                        new ZLinkMessageFlowEvent(
                                ZLinkMessageFlowOutcome.SENT,
                                ZLinkDispatchErrorSurface.CHANNEL,
                                ZLinkDispatchMessageKind.REQUEST,
                                reqPacket,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null,
                                null));
            }
            runtime.requestClient(target, requestParts, remaining, requestAdmission, result);
        } catch (RuntimeException | Error failure) {
            result.rejectSubmission(failure);
        }
        return result;
    }

    private <TReply> CompletionStage<TReply> submitMesh(
            ZLinkInternalSpotNode node,
            Duration timeout,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started) {
        ZLinkApplicationMetadata metadata =
                this.metadata == null ? ZLinkApplicationMetadata.empty() : this.metadata;
        var operationId = ZLinkServiceOperationIds.next();
        List<Message> parts =
                runtime.registeredEnvelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata.values(),
                        operationId,
                        channelNames,
                        names);
        var result =
                requestResult(
                        replyType,
                        ZLinkDispatchErrorSurface.ROUTE_MESH_CHANNEL,
                        metric,
                        started,
                        operationId,
                        parts);
        try {
            runtime.requestChannel(
                    operationId,
                    node,
                    channelName,
                    MetadataFrame.getDefaultInstance(),
                    parts,
                    timeout,
                    requestAdmission,
                    result);
        } catch (RuntimeException | Error failure) {
            result.rejectSubmission(failure);
        }
        return result;
    }

    private <TReply> ZLinkServiceOperationRegistry.Operation<TReply> requestResult(
            Class<TReply> replyType,
            ZLinkDispatchErrorSurface surface,
            ZLinkRequestMetrics.Series metric,
            long started) {
        return requestResult(
                replyType, surface, metric, started, ZLinkServiceOperationIds.next(), null);
    }

    private <TReply> ZLinkServiceOperationRegistry.Operation<TReply> requestResult(
            Class<TReply> replyType,
            ZLinkDispatchErrorSurface surface,
            ZLinkRequestMetrics.Series metric,
            long started,
            java.util.UUID id,
            List<Message> requestParts) {
        return ZLinkServiceOperationRegistry.<ZLinkBackendReceived, TReply>prepareOperation(
                id,
                reply -> runtime.decodeReply(reply, replyType),
                null,
                ZLinkChannelCallRuntime::requestFailure,
                (result, error) -> {
                    if (requestParts != null) ZLinkFrameworkMultipartView.closeAll(requestParts);
                    completeMetric(metric, started, error);
                    ZLinkMessageFlowTracer.TerminalTracePoint terminal =
                            runtime.flow().beginRequestTerminal(error, result);
                    if (terminal != null) {
                        terminal.trace(
                                new ZLinkMessageFlowEvent(
                                        ZLinkMessageFlowOutcome.REPLY_RECEIVED,
                                        surface,
                                        ZLinkDispatchMessageKind.REQUEST,
                                        packetName.orElse(null),
                                        surface == ZLinkDispatchErrorSurface.CHANNEL
                                                ? null
                                                : channelName,
                                        null,
                                        null,
                                        null,
                                        null,
                                        null,
                                        null));
                    }
                });
    }

    private void completeMetric(
            ZLinkRequestMetrics.Series metric, long started, Throwable failure) {
        ZLinkRequestMetrics.complete(
                metric,
                started == ZLinkRequestMetrics.NO_START
                        ? -1L
                        : ZLinkRequestMetrics.elapsed(started, runtime.nanoTime()),
                failure);
    }

    @Override
    public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .requireYieldAllowed("Channel request");
        return ZLinkSerialExecutionQueue.yieldCurrent(submit(replyType));
    }
}
