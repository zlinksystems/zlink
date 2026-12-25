package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkPublishCall;
import systems.zlink.framework.channels.ZLinkRequestCall;
import systems.zlink.framework.channels.ZLinkRequestStage;
import systems.zlink.framework.channels.ZLinkSendCall;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.calls.ZLinkRequestStages;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRequestMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.internal.spots.ZLinkInstanceSpotCallRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkApplicationMetadata;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkSpotRequestCall;
import systems.zlink.framework.spots.ZLinkSpotSendCall;

import java.nio.charset.StandardCharsets;
import java.time.Duration;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Function;
import java.util.function.Supplier;

final class DefaultSpotOutbound implements ZLinkSpotOutbound {
    private final Runnable callAdmission;
    private final ZLinkBackendSpot backendSpot;
    private final String meshName;
    private final String publisherChannelName;
    private final ZLinkMessageSerializer serializer;
    private final Function<Class<?>, String> contentTypeResolver;
    private final ZLinkSpotRouteMessages routeMessages;
    private final ZLinkSpotRoutedOutbound routed;
    private final ZLinkSpotDirectOutbound direct;
    private final ZLinkSpotPublisherRuntime publishers;
    private final ZLinkChannelRuntime channels;
    private final ZLinkServiceOperationRegistry spotOperations;
    private final boolean routeMeshEnabled;
    private final Duration defaultRequestTimeout;
    private final Supplier<SpotTransportAddressResolver> spotAddressResolver;
    private final ZLinkInstanceSpotCallRuntime instanceSpots;

    DefaultSpotOutbound(
            ZLinkBackendSpot backendSpot,
            String meshName,
            String publisherChannelName,
            ZLinkMessageSerializer serializer,
            Function<Class<?>, String> contentTypeResolver,
            ZLinkSpotRoutedOutbound routed,
            ZLinkSpotDirectOutbound direct,
            ZLinkSpotPublisherRuntime publishers,
            ZLinkChannelRuntime channels,
            ZLinkServiceOperationRegistry spotOperations,
            boolean routeMeshEnabled,
            Duration defaultRequestTimeout,
            Supplier<SpotTransportAddressResolver> spotAddressResolver,
            ZLinkInstanceSpotCallRuntime instanceSpots) {
        this.callAdmission = direct == null ? () -> {} : direct::admitCall;
        this.backendSpot = backendSpot;
        this.meshName = meshName;
        this.publisherChannelName = publisherChannelName;
        this.serializer = serializer;
        this.contentTypeResolver = contentTypeResolver;
        this.routeMessages = new ZLinkSpotRouteMessages(serializer);
        this.routed = routed;
        this.direct = direct;
        this.publishers = publishers;
        this.channels = channels;
        this.spotOperations = spotOperations;
        this.routeMeshEnabled = routeMeshEnabled;
        this.defaultRequestTimeout = defaultRequestTimeout;
        this.spotAddressResolver = spotAddressResolver;
        this.instanceSpots = instanceSpots;
    }

    @Override
    public ZLinkSpotSendCall sendToSpot(String spotId, Object message) {
        rejectAfterRelocationReady("sendToSpot");
        ZLinkPayloadEncoding.EncodedPayload encoded =
                encodeOutgoing(ZLinkDispatchMessageKind.SEND, spotId, message);
        return new DeferredSpotSendCall(
                spotId,
                encoded.payload(),
                Optional.of(encoded.packetName()),
                encoded.contentType());
    }

    @Override
    public ZLinkSpotRequestCall requestToSpot(String spotId, Object request) {
        rejectAfterRelocationReady("requestToSpot");
        ZLinkPayloadEncoding.EncodedPayload encoded =
                encodeOutgoing(ZLinkDispatchMessageKind.REQUEST, spotId, request);
        return new DeferredSpotRequestCall(
                spotId,
                encoded.payload(),
                Optional.of(encoded.packetName()),
                defaultRequestTimeout,
                encoded.contentType());
    }

    private ZLinkPayloadEncoding.EncodedPayload encodeOutgoing(
            ZLinkDispatchMessageKind kind, String spotId, Object message) {
        try {
            return ZLinkPayloadEncoding.encode(
                    serializer,
                    message,
                    contentTypeResolver.apply(ZLinkPayloadEncoding.declaredType(message)));
        } catch (RuntimeException failure) {
            if (direct != null) direct.reportEncodeFailure(kind, spotId, message, failure);
            throw failure;
        }
    }

    @Override
    public ZLinkPublishCall publish(String channelName, String topic, Object message) {
        rejectAfterRelocationReady("publish");
        ZLinkPayloadEncoding.EncodedPayload encoded =
                ZLinkPayloadEncoding.encode(
                        serializer,
                        message,
                        contentTypeResolver.apply(ZLinkPayloadEncoding.declaredType(message)));
        if (publisherChannelName != null && publishers.contains(publisherChannelName)) {
            return publishers.call(
                    publisherChannelName,
                    channelName,
                    topic,
                    encoded.payload().getFirst(),
                    Optional.of(encoded.packetName()),
                    encoded.contentType());
        }
        return direct.publish(
                backendSpot,
                channelName,
                topic,
                encoded.payload().getFirst(),
                Optional.of(encoded.packetName()),
                encoded.contentType());
    }

    @Override
    public ZLinkSendCall sendToChannel(String channelName, Object message) {
        rejectAfterRelocationReady("sendToChannel");
        requireChannels(channelName);
        return channels.sendToChannel(channelName, message);
    }

    @Override
    public ZLinkRequestCall requestToChannel(String channelName, Object request) {
        rejectAfterRelocationReady("requestToChannel");
        requireChannels(channelName);
        return channels.requestToChannel(channelName, request);
    }

    private void requireChannels(String channelName) {
        if (channels == null || meshName == null) {
            throw new ZLinkConfigurationException(
                    "channel client is not configured: " + channelName);
        }
    }

    private static void requireRoutingId(RoutingId routingId) {
        if (routingId == null || routingId.size() == 0) {
            throw new ZLinkConfigurationException("routing id is required");
        }
    }

    private SpotTransportAddressResolver resolver() {
        return spotAddressResolver == null ? null : spotAddressResolver.get();
    }

    private final class DeferredSpotSendCall implements ZLinkSpotSendCall, Runnable {
        @Override
        public void run() {
            callAdmission.run();
            rejectAfterRelocationReady("Spot send submit");
        }

        private final AtomicBoolean submitGate;
        private final String target;
        private final ZLinkFrameworkMultipartView payload;
        private final Optional<String> packetName;
        private final String contentType;
        private ZLinkApplicationMetadata metadata;
        private boolean instanceIntent;
        private String stableType;
        private String selectedMesh;

        private DeferredSpotSendCall(
                String target, ZLinkFrameworkMultipartView payload, Optional<String> packetName) {
            this(
                    target,
                    payload,
                    packetName,
                    null,
                    ZLinkApplicationMetadata.empty(),
                    false,
                    null,
                    null);
        }

        private DeferredSpotSendCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                String contentType) {
            this(
                    target,
                    payload,
                    packetName,
                    contentType,
                    ZLinkApplicationMetadata.empty(),
                    false,
                    null,
                    null);
        }

        private DeferredSpotSendCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                String contentType,
                ZLinkApplicationMetadata metadata,
                boolean instanceIntent,
                String stableType,
                String selectedMesh) {
            this(
                    target,
                    payload,
                    packetName,
                    contentType,
                    metadata,
                    instanceIntent,
                    stableType,
                    selectedMesh,
                    new AtomicBoolean());
        }

        private DeferredSpotSendCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                String contentType,
                ZLinkApplicationMetadata metadata,
                boolean instanceIntent,
                String stableType,
                String selectedMesh,
                AtomicBoolean submitGate) {
            this.submitGate = submitGate;
            this.target = Objects.requireNonNull(target, "target");
            this.payload = payload;
            this.packetName = packetName;
            this.contentType = contentType;
            this.metadata = metadata;
            this.instanceIntent = instanceIntent;
            this.stableType = stableType;
            this.selectedMesh = selectedMesh;
        }

        @Override
        public ZLinkSpotSendCall instanceSpot() {
            return withInstanceType(null);
        }

        @Override
        public ZLinkSpotSendCall instanceSpot(String value) {
            return withInstanceType(requireStableType(value));
        }

        private DeferredSpotSendCall withInstanceType(String value) {
            if (instanceIntent) {
                throw new IllegalStateException("instanceSpot was already set");
            }
            instanceIntent = true;
            stableType = value;
            return this;
        }

        @Override
        public ZLinkSpotSendCall inMesh(String value) {
            if (selectedMesh != null) {
                throw new IllegalStateException("inMesh was already set");
            }
            selectedMesh = requireStableType(value);
            return this;
        }

        @Override
        public ZLinkSpotSendCall metadata(String key, String value) {
            metadata = metadata.with(key, value);
            return this;
        }

        @Override
        public ZLinkSpotSendCall metadata(Map<String, String> values) {
            metadata = metadata.withAll(values);
            return this;
        }

        @Override
        public CompletionStage<Void> submit() {
            CompletionStage<Void> duplicate = ZLinkOneWayCalls.beginOneWay(submitGate, this);
            if (duplicate != null) {
                return duplicate;
            }
            boolean instanceIntent = this.instanceIntent;
            String stableType = this.stableType;
            String selectedMesh = this.selectedMesh;
            ZLinkApplicationMetadata metadata = this.metadata;
            long activationDeadline =
                    instanceIntent && instanceSpots != null
                            ? instanceSpots.activationDeadline(selectedMesh)
                            : 0;
            SpotTransportAddressResolver resolver = resolver();
            CompletionStage<Void> stage =
                    SpotTransportAddressResolver.resolveForCall(resolver, target, instanceIntent)
                            .handle(
                                    (address, failure) -> {
                                        if (failure != null) {
                                            return CompletableFuture.<Void>failedFuture(
                                                    unwrap(failure));
                                        }
                                        CompletionStage<Void> submitted =
                                                instanceIntent
                                                        ? instanceSpots == null
                                                                ? CompletableFuture.failedFuture(
                                                                        new ZLinkConfigurationException(
                                                                                "Instance Spot runtime is not configured"))
                                                                : instanceSpots.send(
                                                                        target,
                                                                        stableType,
                                                                        selectedMesh,
                                                                        payload,
                                                                        packetName,
                                                                        contentType,
                                                                        metadata.values(),
                                                                        activationDeadline,
                                                                        address)
                                                        : sendExisting(address, metadata);
                                        return address != null
                                                ? resolver.observeTerminal(target, submitted)
                                                : submitted;
                                    })
                            .thenCompose(Function.identity());
            return ZLinkOneWayCalls.adaptOneWay(stage)
                    .whenComplete((ignored, failure) -> payload.close());
        }

        private CompletionStage<Void> sendExisting(
                SpotTransportAddress address, ZLinkApplicationMetadata metadata) {
            backendSpot.rememberSpotAuthority(
                    address.targetNodeRid(),
                    address.spotId(),
                    address.spotGeneration(),
                    address.authorityOwnerGeneration(),
                    address.ownerLeaseGeneration());
            try {
                return routeMeshEnabled
                        ? routed.submitSend(
                                address.routerChannelId(),
                                address.targetNodeRid(),
                                address.spotId(),
                                address.spotGeneration(),
                                address.targetNodeGeneration(),
                                payload,
                                packetName,
                                contentType,
                                metadata)
                        : direct.submitSend(
                                backendSpot,
                                address.targetNodeRid(),
                                address.spotId(),
                                address.spotGeneration(),
                                address.targetNodeGeneration(),
                                payload,
                                packetName,
                                contentType,
                                metadata);
            } catch (RuntimeException failure) {
                payload.close();
                throw failure;
            }
        }
    }

    private final class DeferredSpotRequestCall implements ZLinkSpotRequestCall, Runnable {
        @Override
        public void run() {
            callAdmission.run();
            rejectAfterRelocationReady("Spot request submit");
        }

        private CompletableFuture<Void> requestAdmission;

        private final AtomicBoolean submitGate;
        private final String target;
        private final ZLinkFrameworkMultipartView payload;
        private final Optional<String> packetName;
        private final String contentType;
        private Duration timeout;
        private ZLinkApplicationMetadata metadata;
        private boolean instanceIntent;
        private String stableType;
        private String selectedMesh;

        private DeferredSpotRequestCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                Duration timeout) {
            this(
                    target,
                    payload,
                    packetName,
                    timeout,
                    null,
                    ZLinkApplicationMetadata.empty(),
                    false,
                    null,
                    null);
        }

        private DeferredSpotRequestCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                Duration timeout,
                String contentType) {
            this(
                    target,
                    payload,
                    packetName,
                    timeout,
                    contentType,
                    ZLinkApplicationMetadata.empty(),
                    false,
                    null,
                    null);
        }

        private DeferredSpotRequestCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                Duration timeout,
                String contentType,
                ZLinkApplicationMetadata metadata,
                boolean instanceIntent,
                String stableType,
                String selectedMesh) {
            this(
                    target,
                    payload,
                    packetName,
                    timeout,
                    contentType,
                    metadata,
                    instanceIntent,
                    stableType,
                    selectedMesh,
                    new AtomicBoolean());
        }

        private DeferredSpotRequestCall(
                String target,
                ZLinkFrameworkMultipartView payload,
                Optional<String> packetName,
                Duration timeout,
                String contentType,
                ZLinkApplicationMetadata metadata,
                boolean instanceIntent,
                String stableType,
                String selectedMesh,
                AtomicBoolean submitGate) {
            this.submitGate = submitGate;
            this.target = Objects.requireNonNull(target, "target");
            this.payload = payload;
            this.packetName = packetName;
            this.contentType = contentType;
            this.timeout = timeout;
            this.metadata = metadata;
            this.instanceIntent = instanceIntent;
            this.stableType = stableType;
            this.selectedMesh = selectedMesh;
        }

        @Override
        public ZLinkSpotRequestCall instanceSpot() {
            return withInstanceType(null);
        }

        @Override
        public ZLinkSpotRequestCall instanceSpot(String value) {
            return withInstanceType(requireStableType(value));
        }

        private DeferredSpotRequestCall withInstanceType(String value) {
            if (instanceIntent) {
                throw new IllegalStateException("instanceSpot was already set");
            }
            instanceIntent = true;
            stableType = value;
            return this;
        }

        @Override
        public ZLinkSpotRequestCall inMesh(String value) {
            if (selectedMesh != null) {
                throw new IllegalStateException("inMesh was already set");
            }
            selectedMesh = requireStableType(value);
            return this;
        }

        @Override
        public ZLinkSpotRequestCall metadata(String key, String value) {
            metadata = metadata.with(key, value);
            return this;
        }

        @Override
        public ZLinkSpotRequestCall metadata(Map<String, String> values) {
            metadata = metadata.withAll(values);
            return this;
        }

        @Override
        public ZLinkSpotRequestCall timeout(Duration value) {
            this.timeout = value;
            return this;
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
            boolean instanceIntent = this.instanceIntent;
            String stableType = this.stableType;
            String selectedMesh = this.selectedMesh;
            ZLinkApplicationMetadata metadata = this.metadata;
            long started =
                    ZLinkRequestMetrics.durationEnabled()
                            ? System.nanoTime()
                            : ZLinkRequestMetrics.NO_START;
            String metricMeshName =
                    instanceIntent && instanceSpots != null
                            ? instanceSpots.metricMeshName(selectedMesh, meshName)
                            : meshName;
            ZLinkRequestMetrics.Series metric =
                    instanceIntent
                            ? ZLinkRequestMetrics.instanceSpot(metricMeshName)
                            : ZLinkRequestMetrics.spot(meshName);
            ZLinkRequestMetrics.start(metric);
            SpotTransportAddressResolver resolver = resolver();
            CompletableFuture<TReply> stage = ZLinkCompletionBridge.newCancellationFuture();
            try {
                SpotTransportAddressResolver.request(
                        resolver,
                        target,
                        instanceIntent,
                        timeout == null ? defaultRequestTimeout : timeout,
                        System::nanoTime,
                        spotOperations,
                        stage,
                        (address, operation) -> {
                            if (instanceIntent) {
                                return instanceSpots == null
                                        ? CompletableFuture.failedFuture(
                                                new ZLinkConfigurationException(
                                                        "Instance Spot runtime is not configured"))
                                        : activateRequest(
                                                replyType,
                                                resolver,
                                                address,
                                                operation,
                                                stableType,
                                                selectedMesh,
                                                metadata);
                            }
                            return resolver.observeTerminal(
                                    target,
                                    requestExisting(address, replyType, operation, metadata));
                        },
                        ignored -> {});
            } catch (RuntimeException | Error failure) {
                payload.close();
                ZLinkRequestMetrics.complete(
                        metric,
                        started == ZLinkRequestMetrics.NO_START
                                ? -1L
                                : ZLinkRequestMetrics.elapsed(started, System.nanoTime()),
                        failure);
                throw failure;
            }
            CompletionStage<TReply> result =
                    stage.whenComplete((ignored, failure) -> payload.close());
            result.whenComplete(
                    (ignored, failure) ->
                            ZLinkRequestMetrics.complete(
                                    metric,
                                    started == ZLinkRequestMetrics.NO_START
                                            ? -1L
                                            : ZLinkRequestMetrics.elapsed(
                                                    started, System.nanoTime()),
                                    failure));
            return ZLinkSerialExecutionQueue.manageCurrent(result);
        }

        private <TReply> CompletionStage<TReply> activateRequest(
                Class<TReply> replyType,
                SpotTransportAddressResolver resolver,
                SpotTransportAddress readyRoute,
                ZLinkServiceOperationRegistry.Operation<TReply> operation,
                String stableType,
                String selectedMesh,
                ZLinkApplicationMetadata metadata) {
            return instanceSpots.request(
                    target,
                    stableType,
                    selectedMesh,
                    copyPayload(),
                    packetName,
                    contentType,
                    metadata.values(),
                    spotOperations,
                    operation,
                    parts -> {
                        try {
                            return routeMessages.decodeReply(parts, replyType, packetName);
                        } finally {
                            Message.closeAll(parts);
                        }
                    },
                    readyRoute,
                    resolver,
                    requestAdmission);
        }

        private <TReply> CompletionStage<TReply> requestExisting(
                SpotTransportAddress address,
                Class<TReply> replyType,
                ZLinkServiceOperationRegistry.Operation<?> operation,
                ZLinkApplicationMetadata metadata) {
            backendSpot.rememberSpotAuthority(
                    address.targetNodeRid(),
                    address.spotId(),
                    address.spotGeneration(),
                    address.authorityOwnerGeneration(),
                    address.ownerLeaseGeneration());
            Message transportPayload = copyPayload();
            try {
                return routeMeshEnabled
                        ? routed.submitRequest(
                                address.routerChannelId(),
                                address.targetNodeRid(),
                                address.spotId(),
                                address.spotGeneration(),
                                address.targetNodeGeneration(),
                                transportPayload,
                                packetName,
                                contentType,
                                metadata,
                                spotOperations,
                                operation,
                                replyType,
                                requestAdmission)
                        : direct.submitRequest(
                                backendSpot,
                                address.targetNodeRid(),
                                address.spotId(),
                                address.spotGeneration(),
                                address.targetNodeGeneration(),
                                transportPayload,
                                packetName,
                                contentType,
                                metadata,
                                spotOperations,
                                operation,
                                replyType,
                                requestAdmission);
            } catch (RuntimeException failure) {
                transportPayload.close();
                throw failure;
            }
        }

        private Message copyPayload() {
            return payload.detachFirst();
        }

        @Override
        public <TReply> CompletionStage<TReply> yield(Class<TReply> replyType) {
            return ZLinkSerialExecutionQueue.yieldCurrent(submit(replyType, true));
        }
    }

    private static RuntimeException unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current instanceof RuntimeException runtime
                ? runtime
                : new RuntimeException(current);
    }

    private static String requireStableType(String value) {
        if (value == null
                || value.isBlank()
                || value.indexOf('\0') >= 0
                || value.getBytes(StandardCharsets.UTF_8).length > 255) {
            throw new IllegalArgumentException("value must be 1..255 UTF-8 bytes without NUL");
        }
        return value;
    }

    private static void rejectAfterRelocationReady(String operation) {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectAfterRelocationReady(operation);
    }
}
