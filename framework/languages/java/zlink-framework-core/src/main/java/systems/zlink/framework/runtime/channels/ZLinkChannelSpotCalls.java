package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.spots.ZLinkSpotSendCall;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Supplier;

final class RouteSpotSendCall implements ZLinkSpotSendCall, Runnable {
    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private SpotTransportAddressResolver resolver;
    private Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots;
    private final String target;
    final ZLinkFrameworkMultipartView payload;
    private final Optional<String> packetName;
    private final String contentType;
    private final boolean instanceIntent;
    private final String stableType;
    private final String selectedMesh;
    private final ZLinkApplicationMetadata metadata;

    RouteSpotSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName) {
        this(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                ZLinkChannelContentTypeFrame.DEFAULT_CONTENT_TYPE,
                false,
                null,
                null,
                ZLinkApplicationMetadata.empty());
    }

    RouteSpotSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            String contentType,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private RouteSpotSendCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            String contentType,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.resolver = resolver;
        this.instanceSpots = instanceSpots;
        this.target = target;
        this.payload = payload;
        this.packetName = packetName;
        this.contentType = contentType;
        this.instanceIntent = instanceIntent;
        this.stableType = stableType;
        this.selectedMesh = selectedMesh;
        this.metadata = metadata;
    }

    public ZLinkSendCall packetName(String packetName) {
        return new RouteSpotSendCall(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                Optional.of(packetName),
                contentType,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                submitGate,
                host);
    }

    RouteSpotSendCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            String contentType,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        resolver = live.spotAddressResolverForCalls();
        instanceSpots = live::instanceSpotsForCalls;
    }

    @Override
    public ZLinkSpotSendCall instanceSpot() {
        return withInstanceType(null);
    }

    @Override
    public ZLinkSpotSendCall instanceSpot(String value) {
        return withInstanceType(SpotCallAddresses.requireText(value));
    }

    private RouteSpotSendCall withInstanceType(String value) {
        if (instanceIntent) throw new IllegalStateException("instanceSpot was already set");
        return new RouteSpotSendCall(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                true,
                value,
                selectedMesh,
                metadata,
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotSendCall inMesh(String value) {
        if (selectedMesh != null) throw new IllegalStateException("inMesh was already set");
        return new RouteSpotSendCall(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                instanceIntent,
                stableType,
                SpotCallAddresses.requireText(value),
                metadata,
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotSendCall metadata(String key, String value) {
        return new RouteSpotSendCall(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata.with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotSendCall metadata(Map<String, String> values) {
        return new RouteSpotSendCall(
                runtime,
                channelName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                contentType,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata.withAll(values),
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
            var operationFlow =
                    systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext.current();
            ZLinkInstanceSpotCallRuntime activation =
                    instanceSpots == null ? null : instanceSpots.get();
            long activationDeadline =
                    instanceIntent && activation != null
                            ? activation.activationDeadline(selectedMesh)
                            : 0;
            CompletionStage<Void> stage =
                    SpotTransportAddressResolver.resolveForCall(resolver, target, instanceIntent)
                            .handle(
                                    (address, failure) ->
                                            systems.zlink.framework.runtime.internal.diagnostics
                                                    .ZLinkFlowContext.call(
                                                    operationFlow,
                                                    () -> {
                                                        if (failure != null) {
                                                            return CompletableFuture
                                                                    .<Void>failedFuture(
                                                                            SpotCallAddresses
                                                                                    .unwrap(
                                                                                            failure));
                                                        }
                                                        CompletionStage<Void> submitted =
                                                                instanceIntent
                                                                        ? activation == null
                                                                                ? CompletableFuture
                                                                                        .failedFuture(
                                                                                                new ZLinkConfigurationException(
                                                                                                        "Instance"
                                                                                                                + " Spot"
                                                                                                                + " runtime"
                                                                                                                + " is not"
                                                                                                                + " configured"))
                                                                                : activation.send(
                                                                                        target,
                                                                                        stableType,
                                                                                        selectedMesh,
                                                                                        payload,
                                                                                        packetName,
                                                                                        contentType,
                                                                                        metadata
                                                                                                .values(),
                                                                                        activationDeadline,
                                                                                        address)
                                                                        : submitExisting(address);
                                                        return resolver != null
                                                                ? resolver.observeTerminal(
                                                                        target, submitted)
                                                                : submitted;
                                                    }))
                            .thenCompose(java.util.function.Function.identity());
            return ZLinkOneWayCalls.adaptOneWay(stage);
        }
    }

    private CompletionStage<Void> submitExisting(SpotTransportAddress address) {
        List<Message> sendParts =
                ZLinkChannelCallRuntime.envelopeParts(
                        systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope.KIND_COMMAND,
                        channelName,
                        packetName,
                        payload,
                        contentType,
                        metadata.values());
        try {
            return runtime.sendToSpot(
                            address.routerChannelId(),
                            address.targetNodeRid(),
                            address.spotId(),
                            address.spotGeneration(),
                            address.targetNodeGeneration(),
                            address.authorityOwnerGeneration(),
                            address.ownerLeaseGeneration(),
                            sendParts)
                    .whenComplete(
                            (ignored, error) -> ZLinkFrameworkMultipartView.closeAll(sendParts));
        } catch (RuntimeException error) {
            ZLinkFrameworkMultipartView.closeAll(sendParts);
            throw error;
        }
    }
}

final class RouteSpotRequestCall implements ZLinkSpotRequestCall, Runnable {
    private CompletableFuture<Void> requestAdmission;

    private final AtomicBoolean submitGate;
    private final java.util.function.Supplier<ZLinkChannelRuntime> host;
    private ZLinkChannelCallRuntime runtime;
    private final String channelName;
    private String callerMeshName;
    private SpotTransportAddressResolver resolver;
    private Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots;
    private final String target;
    final ZLinkFrameworkMultipartView payload;
    private final Optional<String> packetName;
    private final Duration timeout;
    private final Duration defaultTimeout;
    private final String contentType;
    private final ZLinkChannelEnvelope.PreparedNames channelNames;
    private final ZLinkChannelEnvelope.PreparedNames names;
    private final boolean instanceIntent;
    private final String stableType;
    private final String selectedMesh;
    private final ZLinkApplicationMetadata metadata;

    RouteSpotRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            String callerMeshName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            Duration defaultTimeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata) {
        this(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                new AtomicBoolean(),
                null);
    }

    private RouteSpotRequestCall(
            ZLinkChannelCallRuntime runtime,
            String channelName,
            String callerMeshName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            Duration defaultTimeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata,
            AtomicBoolean submitGate,
            java.util.function.Supplier<ZLinkChannelRuntime> host) {
        this.submitGate = submitGate;
        this.host = host;
        this.runtime = runtime;
        this.channelName = channelName;
        this.callerMeshName = callerMeshName;
        this.resolver = resolver;
        this.instanceSpots = instanceSpots;
        this.target = target;
        this.payload = payload;
        this.packetName = packetName;
        this.timeout = timeout;
        this.defaultTimeout = defaultTimeout;
        this.contentType = contentType;
        this.channelNames = channelNames;
        this.names = names;
        this.instanceIntent = instanceIntent;
        this.stableType = stableType;
        this.selectedMesh = selectedMesh;
        this.metadata = metadata;
    }

    public ZLinkRequestCall packetName(String packetName) {
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                Optional.of(packetName),
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                submitGate,
                host);
    }

    RouteSpotRequestCall(
            java.util.function.Supplier<ZLinkChannelRuntime> host,
            String channelName,
            String callerMeshName,
            SpotTransportAddressResolver resolver,
            Supplier<ZLinkInstanceSpotCallRuntime> instanceSpots,
            String target,
            ZLinkFrameworkMultipartView payload,
            Optional<String> packetName,
            Duration timeout,
            Duration defaultTimeout,
            String contentType,
            ZLinkChannelEnvelope.PreparedNames channelNames,
            ZLinkChannelEnvelope.PreparedNames names,
            boolean instanceIntent,
            String stableType,
            String selectedMesh,
            ZLinkApplicationMetadata metadata) {
        this(
                null,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                new AtomicBoolean(),
                host);
    }

    @Override
    public void run() {
        if (host == null) return;
        ZLinkChannelRuntime live = host.get();
        runtime = live.callRuntimeForCalls();
        resolver = live.spotAddressResolverForCalls();
        instanceSpots = live::instanceSpotsForCalls;
        callerMeshName = live.requestSourceMeshName();
    }

    @Override
    public ZLinkSpotRequestCall instanceSpot() {
        return withInstanceType(null);
    }

    @Override
    public ZLinkSpotRequestCall instanceSpot(String value) {
        return withInstanceType(SpotCallAddresses.requireText(value));
    }

    private RouteSpotRequestCall withInstanceType(String value) {
        if (instanceIntent) throw new IllegalStateException("instanceSpot was already set");
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                true,
                value,
                selectedMesh,
                metadata,
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotRequestCall inMesh(String value) {
        if (selectedMesh != null) throw new IllegalStateException("inMesh was already set");
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                SpotCallAddresses.requireText(value),
                metadata,
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotRequestCall metadata(String key, String value) {
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata.with(key, value),
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotRequestCall metadata(Map<String, String> values) {
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata.withAll(values),
                submitGate,
                host);
    }

    @Override
    public ZLinkSpotRequestCall timeout(Duration timeout) {
        return new RouteSpotRequestCall(
                runtime,
                channelName,
                callerMeshName,
                resolver,
                instanceSpots,
                target,
                payload,
                packetName,
                timeout,
                defaultTimeout,
                contentType,
                channelNames,
                names,
                instanceIntent,
                stableType,
                selectedMesh,
                metadata,
                submitGate,
                host);
    }

    @Override
    public <TReply> ZLinkRequestStage<TReply> submit(Class<TReply> replyType) {
        return submit(replyType, false);
    }

    private <TReply> ZLinkRequestStage<TReply> submit(
            Class<TReply> replyType, boolean releaseTurn) {
        ZLinkSuspendInvocationContext.validateSpotRequest(target, releaseTurn);
        CompletionStage<TReply> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
        if (duplicate != null)
            return ZLinkRequestStages.observe(duplicate, new CompletableFuture<>());
        requestAdmission = new CompletableFuture<>();
        return ZLinkRequestStages.observe(submitReply(replyType), requestAdmission);
    }

    private <TReply> CompletionStage<TReply> submitReply(Class<TReply> replyType) {
        long started =
                ZLinkRequestMetrics.durationEnabled()
                        ? runtime.nanoTime()
                        : ZLinkRequestMetrics.NO_START;
        try (var flowScope = runtime.enterApplicationFlow()) {
            ZLinkInstanceSpotCallRuntime activation;
            try {
                activation = instanceSpots == null ? null : instanceSpots.get();
            } catch (RuntimeException | Error failure) {
                ZLinkRequestMetrics.Series metric =
                        instanceIntent
                                ? ZLinkRequestMetrics.instanceSpot(callerMeshName)
                                : ZLinkRequestMetrics.spot(callerMeshName);
                ZLinkRequestMetrics.start(metric);
                ZLinkRequestMetrics.complete(
                        metric,
                        started == ZLinkRequestMetrics.NO_START
                                ? -1L
                                : ZLinkRequestMetrics.elapsed(started, runtime.nanoTime()),
                        failure);
                throw failure;
            }
            String metricMeshName =
                    instanceIntent && activation != null
                            ? activation.metricMeshName(selectedMesh, callerMeshName)
                            : callerMeshName;
            ZLinkRequestMetrics.Series metric =
                    instanceIntent
                            ? ZLinkRequestMetrics.instanceSpot(metricMeshName)
                            : ZLinkRequestMetrics.spot(metricMeshName);
            ZLinkRequestMetrics.start(metric);
            CompletableFuture<TReply> result =
                    systems.zlink.framework.runtime.internal.ZLinkCompletionBridge
                            .newCancellationFuture(
                                    failure ->
                                            ZLinkRequestMetrics.complete(
                                                    metric,
                                                    started == ZLinkRequestMetrics.NO_START
                                                            ? -1L
                                                            : ZLinkRequestMetrics.elapsed(
                                                                    started, runtime.nanoTime()),
                                                    failure));
            try {
                SpotTransportAddressResolver.request(
                        resolver,
                        target,
                        instanceIntent,
                        effectiveTimeout(),
                        runtime::nanoTime,
                        runtime.operations,
                        result,
                        (address, operation) -> {
                            if (instanceIntent) {
                                return activation == null
                                        ? CompletableFuture.failedFuture(
                                                new ZLinkConfigurationException(
                                                        "Instance Spot runtime is not configured"))
                                        : activateRequest(
                                                activation, replyType, address, operation);
                            }
                            return resolver.observeTerminal(
                                    target, submitExisting(address, replyType, operation));
                        },
                        ignored -> {});
            } catch (RuntimeException | Error failure) {
                ZLinkRequestMetrics.complete(
                        metric,
                        started == ZLinkRequestMetrics.NO_START
                                ? -1L
                                : ZLinkRequestMetrics.elapsed(started, runtime.nanoTime()),
                        failure);
                throw failure;
            }
            return ZLinkSerialExecutionQueue.manageCurrent(result);
        }
    }

    private Duration effectiveTimeout() {
        return timeout != null
                ? timeout
                : host != null ? host.get().effectiveRouteTimeout(null) : defaultTimeout;
    }

    private <TReply> CompletionStage<TReply> activateRequest(
            ZLinkInstanceSpotCallRuntime activation,
            Class<TReply> replyType,
            SpotTransportAddress readyRoute,
            ZLinkServiceOperationRegistry.Operation<TReply> operation) {
        return activation.request(
                target,
                stableType,
                selectedMesh,
                payload.getFirst(),
                packetName,
                contentType,
                metadata.values(),
                runtime.operations,
                operation,
                parts -> {
                    try {
                        return runtime.decodeSpotReply(parts, replyType);
                    } finally {
                        Message.closeAll(parts);
                    }
                },
                readyRoute,
                resolver,
                requestAdmission);
    }

    private <TReply> CompletionStage<TReply> submitExisting(
            SpotTransportAddress address,
            Class<TReply> replyType,
            ZLinkServiceOperationRegistry.Operation<?> operation) {
        UUID operationId = operation.id();
        List<Message> requestParts =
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
        var request =
                runtime.requestToSpot(
                        address.routerChannelId(),
                        address.targetNodeRid(),
                        address.spotId(),
                        address.spotGeneration(),
                        address.targetNodeGeneration(),
                        address.authorityOwnerGeneration(),
                        address.ownerLeaseGeneration(),
                        requestParts,
                        operation,
                        requestAdmission);
        var decoded =
                request.handle(
                        (replyParts, failure) -> {
                            try {
                                if (failure != null) {
                                    throw SpotCallAddresses.unwrap(failure);
                                }
                                return runtime.decodeSpotReply(replyParts, replyType);
                            } finally {
                                ZLinkFrameworkMultipartView.closeAll(requestParts);
                                if (replyParts != null) {
                                    replyParts.forEach(Message::close);
                                }
                            }
                        });
        systems.zlink.framework.runtime.internal.ZLinkCompletionBridge.forwardCancellation(
                decoded.toCompletableFuture(), request);
        return decoded;
    }

    @Override
    public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
        return ZLinkSerialExecutionQueue.yieldCurrent(submit(replyType, true));
    }
}

final class SpotCallAddresses {
    private SpotCallAddresses() {}

    static RuntimeException unwrap(Throwable failure) {
        Throwable current = failure;
        while (current instanceof CompletionException && current.getCause() != null)
            current = current.getCause();
        return current instanceof RuntimeException runtime
                ? runtime
                : new RuntimeException(current);
    }

    static String requireText(String value) {
        if (value == null
                || value.isBlank()
                || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException("value must be 1..255 UTF-8 bytes without NUL");
        }
        return value;
    }
}
