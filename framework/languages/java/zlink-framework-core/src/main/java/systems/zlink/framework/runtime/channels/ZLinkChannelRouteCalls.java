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
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.runtime.messaging.ZLinkRequestDeadline;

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
import java.util.concurrent.atomic.AtomicIntegerFieldUpdater;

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
    private ZLinkApplicationMetadata metadata;
    private ZLinkApplicationMetadata submittedMetadata;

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
        metadata =
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value);
        return this;
    }

    @Override
    public ZLinkSendCall metadata(Map<String, String> values) {
        metadata = (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values);
        return this;
    }

    @Override
    public CompletionStage<Void> submit() {
        CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null) {
            return duplicate;
        }
        submittedMetadata = metadata;
        try (var flowScope = runtime.enterApplicationFlow()) {
            return sockets.submitToNode(
                    channelName, null, null, (router, timeout) -> submitRouter(router), this, this);
        }
    }

    private CompletionStage<Void> submitRouter(ZLinkBackendRouterSocket router) {
        if (submittedMetadata != null) {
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
                submittedMetadata == null ? ZLinkApplicationMetadata.empty() : submittedMetadata;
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
    private Duration timeout;
    private final String contentType;
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private ZLinkApplicationMetadata metadata;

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
        metadata =
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value);
        return this;
    }

    @Override
    public ZLinkRequestCall metadata(Map<String, String> values) {
        metadata = (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values);
        return this;
    }

    @Override
    public ZLinkRequestCall timeout(Duration value) {
        Objects.requireNonNull(value, "timeout");
        timeout = value;
        return this;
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
        ZLinkApplicationMetadata selectedMetadata = metadata;
        try (var flowScope = runtime.enterApplicationFlow()) {
            return ZLinkSerialExecutionQueue.manageCurrent(
                    sockets.submitToNode(
                            channelName,
                            timeout,
                            defaultTimeout,
                            (router, effectiveTimeout) ->
                                    submitRouter(
                                            router,
                                            effectiveTimeout,
                                            replyType,
                                            metric,
                                            started,
                                            selectedMetadata),
                            (node, effectiveTimeout) ->
                                    submitNode(
                                            node,
                                            effectiveTimeout,
                                            replyType,
                                            metric,
                                            started,
                                            selectedMetadata),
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
            long started,
            ZLinkApplicationMetadata selectedMetadata) {
        if (selectedMetadata != null) {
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
            long started,
            ZLinkApplicationMetadata selectedMetadata) {
        ZLinkApplicationMetadata metadata =
                selectedMetadata == null ? ZLinkApplicationMetadata.empty() : selectedMetadata;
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
                        null,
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
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private ZLinkApplicationMetadata metadata;
    private ZLinkApplicationMetadata submittedMetadata;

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
                null,
                null,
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
        this(runtime, channelName, sockets, payload, packetName, contentType, null, null, metadata);
    }

    ChannelSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                sockets,
                payload,
                packetName,
                contentType,
                channelNames,
                names,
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
        this.payload = payload;
        this.packetName = packetName;
        this.contentType = contentType;
        this.channelNames = channelNames;
        this.names = names;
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
        this(host, channelName, sockets, payload, packetName, contentType, null, null, metadata);
    }

    ChannelSendCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                sockets,
                payload,
                packetName,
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
    public ZLinkSendCall metadata(String key, String value) {
        metadata =
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value);
        return this;
    }

    @Override
    public ZLinkSendCall metadata(Map<String, String> values) {
        metadata = (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values);
        return this;
    }

    @Override
    public CompletionStage<Void> submit() {
        CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null) {
            return duplicate;
        }
        submittedMetadata = metadata;
        try (var flowScope = runtime.enterApplicationFlow()) {
            ZLinkClientServerClientRuntime client = sockets.clientServerClient(channelName);
            if (client != null) {
                return submitClientDirect(client);
            }
            return ZLinkOneWayCalls.adaptOneWay(
                    sockets.submitToChannel(channelName, null, null, this, this));
        }
    }

    private CompletionStage<Void> submitClientDirect(ZLinkClientServerClientRuntime client) {
        if (sockets.isClosing()) {
            payload.close();
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                            "channel runtime is shutting down"));
        }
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
        Message record;
        try {
            record =
                    ZLinkChannelEnvelope.encodeChannelRecord(
                            ZLinkChannelEnvelope.create(
                                    ZLinkChannelEnvelope.KIND_COMMAND,
                                    channelName,
                                    packetName == null ? "" : packetName,
                                    contentType,
                                    null,
                                    submittedMetadata == null
                                            ? Map.of()
                                            : submittedMetadata.values(),
                                    ZLinkFlowContext.current(),
                                    null),
                            payload,
                            channelNames,
                            names,
                            names);
        } catch (RuntimeException | Error failure) {
            payload.close();
            return CompletableFuture.failedFuture(failure);
        }
        return client.sendRecord(record);
    }

    @Override
    public void accept(Throwable failure) {
        payload.close();
    }

    @Override
    public CompletionStage<Void> apply(ZLinkInternalSpotNode node, Duration timeout) {
        ZLinkApplicationMetadata metadata =
                submittedMetadata == null ? ZLinkApplicationMetadata.empty() : submittedMetadata;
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
    private static final AtomicIntegerFieldUpdater<ChannelRequestCall> SUBMITTED =
            AtomicIntegerFieldUpdater.newUpdater(ChannelRequestCall.class, "submitted");

    private CompletableFuture<Void> requestAdmission;

    private volatile int submitted;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private ZLinkChannelSocketRegistry sockets;
    private final Duration defaultTimeout;
    final ZLinkFrameworkMultipartView payload;
    private final String packetName;
    private Duration timeout;
    private final String contentType;
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private ZLinkApplicationMetadata metadata;

    ChannelRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            String packetName,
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
                null);
    }

    private ChannelRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            String packetName,
            Duration timeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            ZLinkApplicationMetadata metadata,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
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

    ChannelRequestCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            ZLinkChannelSocketRegistry sockets,
            Duration defaultTimeout,
            ZLinkFrameworkMultipartView payload,
            String packetName,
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
        metadata =
                (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).with(key, value);
        return this;
    }

    @Override
    public ZLinkRequestCall metadata(Map<String, String> values) {
        metadata = (metadata == null ? ZLinkApplicationMetadata.empty() : metadata).withAll(values);
        return this;
    }

    @Override
    public ZLinkRequestCall timeout(Duration value) {
        java.util.Objects.requireNonNull(value, "timeout");
        timeout = value;
        return this;
    }

    @Override
    public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
        return startSubmit(replyType, true);
    }

    private <TReply> ZLinkRequestStage<TReply> startSubmit(
            Class<TReply> replyType, boolean manage) {
        CompletionStage<TReply> duplicate = ZLinkOneWayCalls.beginOneWay(SUBMITTED, this, this);
        if (duplicate != null)
            return ZLinkRequestStages.observe(
                    duplicate, ZLinkCompletionBridge.newCancellationFuture());
        ZLinkClientServerClientRuntime client = sockets.clientServerClient(channelName);
        if (client != null) {
            return submitClientDirect(client, replyType, manage);
        }
        requestAdmission = ZLinkCompletionBridge.newCancellationFuture();
        return ZLinkRequestStages.observe(submitReply(replyType, manage), requestAdmission);
    }

    private <TReply> ZLinkRequestStage<TReply> submitClientDirect(
            ZLinkClientServerClientRuntime client, Class<TReply> replyType, boolean manage) {
        ZLinkRequestMetrics.Series metric =
                ZLinkRequestMetrics.channel(sockets.requestMetricMeshName(channelName));
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? runtime.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        ZLinkApplicationMetadata selectedMetadata = metadata;
        Duration effectiveTimeout =
                sockets.requestTimeoutFast(channelName, timeout, defaultTimeout);
        long deadlineStart = runtime.nanoTime();
        try (var flowScope = runtime.enterApplicationFlow()) {
            if (sockets.isClosing()) {
                payload.close();
                ZLinkFrameworkException closing =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                "channel runtime is shutting down");
                completeMetric(metric, started, closing);
                return ZLinkRequestStages.observeImmediatelyAdmitted(
                        CompletableFuture.failedFuture(closing));
            }
            if (effectiveTimeout == null
                    || effectiveTimeout.isZero()
                    || effectiveTimeout.isNegative()) {
                payload.close();
                ZLinkFrameworkException expired =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                "channel request deadline expired",
                                new TimeoutException("channel request deadline expired"));
                completeMetric(metric, started, expired);
                return ZLinkRequestStages.observeImmediatelyAdmitted(
                        CompletableFuture.failedFuture(expired));
            }
            var operationId = ZLinkServiceOperationIds.next();
            String reqPacket = packetName;
            Message record;
            try {
                record =
                        ZLinkChannelEnvelope.encodeChannelRecord(
                                ZLinkChannelEnvelope.create(
                                        ZLinkChannelEnvelope.KIND_REQUEST,
                                        channelName,
                                        packetName == null ? "" : packetName,
                                        contentType,
                                        null,
                                        selectedMetadata == null
                                                ? Map.of()
                                                : selectedMetadata.values(),
                                        ZLinkFlowContext.current(),
                                        operationId,
                                        ZLinkRequestDeadline.after(effectiveTimeout)),
                                payload,
                                channelNames,
                                names,
                                names);
            } catch (RuntimeException | Error failure) {
                payload.close();
                completeMetric(metric, started, failure);
                return ZLinkRequestStages.observeImmediatelyAdmitted(
                        CompletableFuture.failedFuture(failure));
            }
            long remainingNanos =
                    effectiveTimeout.toNanos() - Math.max(0L, runtime.nanoTime() - deadlineStart);
            if (remainingNanos <= 0L) {
                record.close();
                ZLinkFrameworkException expired =
                        new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                                "channel request deadline expired during serialization",
                                new TimeoutException("channel request deadline expired"));
                completeMetric(metric, started, expired);
                return ZLinkRequestStages.observeImmediatelyAdmitted(
                        CompletableFuture.failedFuture(expired));
            }
            Duration remainingTimeout = Duration.ofNanos(remainingNanos);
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
            ZLinkFlowContext.State ambientFlow = ZLinkFlowContext.current();
            java.util.function.BiConsumer<java.util.concurrent.Future<?>, Throwable> terminalHook =
                    runtime.flow().captureEnabled()
                            ? (future, error) -> {
                                ZLinkMessageFlowTracer.TerminalTracePoint terminal =
                                        runtime.flow().beginRequestTerminal(error, future);
                                if (terminal != null) {
                                    terminal.trace(
                                            new ZLinkMessageFlowEvent(
                                                    ZLinkMessageFlowOutcome.REPLY_RECEIVED,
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
                            }
                            : null;
            return client.requestRecord(
                    record,
                    remainingTimeout,
                    runtime,
                    replyType,
                    metric,
                    started,
                    ambientFlow,
                    terminalHook,
                    manage);
        }
    }

    private <TReply> CompletionStage<TReply> submitReply(Class<TReply> replyType, boolean manage) {
        ZLinkRequestMetrics.Series metric =
                ZLinkRequestMetrics.channel(sockets.requestMetricMeshName(channelName));
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? runtime.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        ZLinkRequestMetrics.start(metric);
        ZLinkApplicationMetadata selectedMetadata = metadata;
        try (var flowScope = runtime.enterApplicationFlow()) {
            CompletionStage<TReply> stage =
                    sockets.submitToChannel(
                            channelName,
                            timeout,
                            defaultTimeout,
                            (node, effectiveTimeout) ->
                                    submitMesh(
                                            node,
                                            effectiveTimeout,
                                            replyType,
                                            metric,
                                            started,
                                            selectedMetadata),
                            failure -> {
                                payload.close();
                                this.<TReply>requestResult(
                                                replyType,
                                                ZLinkDispatchErrorSurface.CHANNEL,
                                                metric,
                                                started)
                                        .rejectSubmission(failure);
                            });
            return manage ? ZLinkSerialExecutionQueue.manageCurrent(stage) : stage;
        }
    }

    private <TReply> CompletionStage<TReply> submitMesh(
            ZLinkInternalSpotNode node,
            Duration timeout,
            Class<TReply> replyType,
            ZLinkRequestMetrics.Series metric,
            long started,
            ZLinkApplicationMetadata selectedMetadata) {
        ZLinkApplicationMetadata metadata =
                selectedMetadata == null ? ZLinkApplicationMetadata.empty() : selectedMetadata;
        var operationId = ZLinkServiceOperationIds.next();
        List<Message> parts =
                runtime.registeredEnvelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_REQUEST,
                        channelName,
                        Optional.ofNullable(packetName),
                        payload,
                        contentType,
                        metadata.values(),
                        operationId,
                        null,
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
        return requestResult(
                surface,
                metric,
                started,
                id,
                requestParts,
                reply -> runtime.decodeReply(reply, replyType));
    }

    private <TReply> ZLinkServiceOperationRegistry.Operation<TReply> requestResult(
            ZLinkDispatchErrorSurface surface,
            ZLinkRequestMetrics.Series metric,
            long started,
            java.util.UUID id,
            List<Message> requestParts,
            java.util.function.Function<ZLinkBackendReceived, TReply> decode) {
        return ZLinkServiceOperationRegistry.<ZLinkBackendReceived, TReply>prepareOperation(
                id,
                decode,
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
                                        packetName,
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
        return ZLinkSerialExecutionQueue.yieldCurrent(startSubmit(replyType, false));
    }
}
