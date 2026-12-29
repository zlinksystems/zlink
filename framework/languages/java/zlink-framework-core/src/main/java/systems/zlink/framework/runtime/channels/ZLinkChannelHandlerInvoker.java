package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.framework.ZLinkHandlerDispatchKind;
import systems.zlink.framework.ZLinkHandlerFilter;
import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.channels.ZLinkPublishMessageContext;
import systems.zlink.framework.channels.ZLinkRouteMessageContext;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker.PreparedMethod;
import systems.zlink.framework.runtime.internal.backend.*;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.json.ZLinkJsonDiagnostic;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.Future;
import java.util.function.Function;
import java.util.function.Supplier;

final class ZLinkChannelHandlerInvoker {
    private final ZLinkMessageSerializer serializer;
    private final ZLinkCodecRegistration codecs;
    private final ZLinkHandlerActivator handlerFactory;
    private final List<Class<? extends ZLinkHandlerFilter>> filterTypes;
    private final String meshName;

    ZLinkChannelHandlerInvoker(
            ZLinkMessageSerializer serializer,
            ZLinkCodecRegistration codecs,
            ZLinkHandlerActivator handlerFactory,
            Executor handlerExecutor,
            List<Class<? extends ZLinkHandlerFilter>> filterTypes) {
        this(serializer, codecs, handlerFactory, handlerExecutor, filterTypes, null);
    }

    ZLinkChannelHandlerInvoker(
            ZLinkMessageSerializer serializer,
            ZLinkCodecRegistration codecs,
            ZLinkHandlerActivator handlerFactory,
            Executor handlerExecutor,
            List<Class<? extends ZLinkHandlerFilter>> filterTypes,
            String meshName) {
        this.serializer = serializer;
        this.codecs = codecs;
        this.handlerFactory = handlerFactory;
        Objects.requireNonNull(handlerExecutor, "handlerExecutor");
        this.filterTypes = filterTypes;
        this.meshName = meshName;
    }

    void prepare(Class<?> type) {
        codecs.prepare(type, serializer);
    }

    <T> CompletionStage<T> executeHandler(Supplier<CompletionStage<T>> operation) {
        try {
            return finishExecuteHandler(Objects.requireNonNull(operation.get(), "handler stage"));
        } catch (RuntimeException error) {
            return CompletableFuture.failedFuture(error);
        }
    }

    <T> CompletionStage<T> finishExecuteHandler(CompletionStage<T> stage) {
        return ZLinkFlowContext.propagate(Objects.requireNonNull(stage, "handler stage"));
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokeSendHandler(
            String channelName, ChannelSendHandlerRegistration registration, ByteBuffer payload) {
        return invokeSendHandler(channelName, registration, payload, Map.of());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokeSendHandler(
            String channelName,
            ChannelSendHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata) {
        return invokeSendHandler(channelName, registration, payload, metadata, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokeSendHandler(
            String channelName,
            ChannelSendHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType) {
        return invokeSendHandler(
                channelName, registration, payload, metadata, wireContentType, null, null);
    }

    CompletionStage<Void> invokeSendHandler(
            String channelName,
            ChannelSendHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType,
            Instant receivedAt,
            Runnable beforeHandler) {
        Object message;
        try {
            message = deserializePayload(payload, registration.messageType(), wireContentType);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(
                    payloadDecodeFailure(
                            channelName, registration.packetName(), wireContentType, ex));
        }
        try {
            ZLinkMessageContext context =
                    new DefaultSendContext(
                            meshName,
                            channelName,
                            registration.packetName(),
                            contentTypeFor(registration.messageType(), wireContentType),
                            metadata,
                            receivedAt);
            return invokeWithFilters(
                    ZLinkHandlerDispatchKind.CHANNEL_SEND,
                    context,
                    registration.handlerType(),
                    registration.invocation(),
                    message,
                    beforeHandler,
                    ignored -> null);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRequestHandler(
            String channelName,
            ChannelRequestHandlerRegistration registration,
            ByteBuffer payload) {
        return invokeRequestHandler(channelName, registration, payload, Map.of());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRequestHandler(
            String channelName,
            ChannelRequestHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata) {
        return invokeRequestHandler(channelName, registration, payload, metadata, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRequestHandler(
            String channelName,
            ChannelRequestHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType) {
        return invokeRequestHandler(
                channelName, registration, payload, metadata, wireContentType, null, null);
    }

    CompletionStage<ZLinkFrameworkMultipartView> invokeRequestHandler(
            String channelName,
            ChannelRequestHandlerRegistration registration,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType,
            Instant receivedAt,
            Runnable beforeHandler) {
        Object request;
        try {
            request = deserializePayload(payload, registration.requestType(), wireContentType);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(
                    payloadDecodeFailure(
                            channelName, registration.packetName(), wireContentType, ex));
        }
        try {
            ZLinkMessageContext context =
                    new DefaultRequestContext(
                            meshName,
                            channelName,
                            registration.packetName(),
                            contentTypeFor(registration.requestType(), wireContentType),
                            metadata,
                            receivedAt);
            CompletionStage<Object> stage =
                    this.<Object>invokeWithFilters(
                            ZLinkHandlerDispatchKind.CHANNEL_REQUEST,
                            context,
                            registration.handlerType(),
                            registration.invocation(),
                            request,
                            beforeHandler,
                            null);
            if (!isSucceededExactFuture(stage)) {
                return stage.thenApply(
                        reply ->
                                ZLinkMessagePayloads.retained(
                                        serializer, reply, registration.replyType()));
            }
            try {
                return CompletableFuture.completedFuture(
                        ZLinkMessagePayloads.retained(
                                serializer,
                                stage.toCompletableFuture().resultNow(),
                                registration.replyType()));
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokePublishHandler(
            String channelName,
            ChannelPublishHandlerRegistration registration,
            String topic,
            ByteBuffer payload) {
        return invokePublishHandler(channelName, registration, topic, payload, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokePublishHandler(
            String channelName,
            ChannelPublishHandlerRegistration registration,
            String topic,
            ByteBuffer payload,
            String wireContentType) {
        Object message;
        try {
            message = deserializePayload(payload, registration.messageType(), wireContentType);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(
                    payloadDecodeFailure(
                            channelName, registration.packetName(), wireContentType, ex));
        }
        try {
            ZLinkPublishMessageContext context =
                    new DefaultPublishContext(
                            channelName,
                            registration.packetName(),
                            topic,
                            contentTypeFor(registration.messageType(), wireContentType));
            return invokeWithFilters(
                    ZLinkHandlerDispatchKind.CLASSIC_FANOUT,
                    context,
                    registration.handlerType(),
                    registration.invocation(),
                    message,
                    null,
                    ignored -> null);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    CompletionStage<Void> invokeRouteSendHandler(
            String channelName,
            ChannelRouteSendHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload) {
        return invokeRouteSendHandler(
                channelName, registration, sourceRoutingId, payload, Map.of());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokeRouteSendHandler(
            String channelName,
            ChannelRouteSendHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata) {
        return invokeRouteSendHandler(
                channelName, registration, sourceRoutingId, payload, metadata, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<Void> invokeRouteSendHandler(
            String channelName,
            ChannelRouteSendHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType) {
        return invokeRouteSendHandler(
                channelName,
                registration,
                sourceRoutingId,
                payload,
                metadata,
                wireContentType,
                null,
                null);
    }

    @SuppressWarnings("unchecked")
    CompletionStage<Void> invokeRouteSendHandler(
            String channelName,
            ChannelRouteSendHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType,
            Instant receivedAt,
            Runnable beforeHandler) {
        Object message;
        try {
            message = deserializePayload(payload, registration.messageType(), wireContentType);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(
                    payloadDecodeFailure(
                            channelName, registration.packetName(), wireContentType, ex));
        }
        try {
            ZLinkRouteMessageContext context =
                    new DefaultRouteSendContext(
                            routeMeshName(channelName),
                            meshName == null || meshName.isBlank() ? null : channelName,
                            registration.packetName(),
                            sourceRoutingId,
                            contentTypeFor(registration.messageType(), wireContentType),
                            metadata,
                            receivedAt);
            return invokeWithFilters(
                    ZLinkHandlerDispatchKind.NODE_DIRECT_SEND,
                    context,
                    registration.handlerType(),
                    registration.invocation(),
                    message,
                    beforeHandler,
                    null);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRouteRequestHandler(
            String channelName,
            ChannelRouteRequestHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload) {
        return invokeRouteRequestHandler(
                channelName, registration, sourceRoutingId, payload, Map.of());
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRouteRequestHandler(
            String channelName,
            ChannelRouteRequestHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata) {
        return invokeRouteRequestHandler(
                channelName, registration, sourceRoutingId, payload, metadata, null);
    }

    @SuppressWarnings({"unchecked", "rawtypes"})
    CompletionStage<ZLinkFrameworkMultipartView> invokeRouteRequestHandler(
            String channelName,
            ChannelRouteRequestHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType) {
        return invokeRouteRequestHandler(
                channelName,
                registration,
                sourceRoutingId,
                payload,
                metadata,
                wireContentType,
                null,
                null);
    }

    CompletionStage<ZLinkFrameworkMultipartView> invokeRouteRequestHandler(
            String channelName,
            ChannelRouteRequestHandlerRegistration registration,
            RoutingId sourceRoutingId,
            ByteBuffer payload,
            Map<String, String> metadata,
            String wireContentType,
            Instant receivedAt,
            Runnable beforeHandler) {
        Object request;
        try {
            request = deserializePayload(payload, registration.requestType(), wireContentType);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(
                    payloadDecodeFailure(
                            channelName, registration.packetName(), wireContentType, ex));
        }
        try {
            ZLinkRouteMessageContext context =
                    new DefaultRouteRequestContext(
                            routeMeshName(channelName),
                            null,
                            registration.packetName(),
                            sourceRoutingId,
                            contentTypeFor(registration.requestType(), wireContentType),
                            metadata,
                            receivedAt);
            return invokeWithFilters(
                    ZLinkHandlerDispatchKind.NODE_DIRECT_REQUEST,
                    context,
                    registration.handlerType(),
                    registration.invocation(),
                    request,
                    beforeHandler,
                    reply ->
                            ZLinkMessagePayloads.retained(
                                    serializer, reply, registration.replyType()));
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    private RuntimeException payloadDecodeFailure(
            String channelName, String packetName, String wireContentType, RuntimeException cause) {
        String message =
                "PayloadDecodeFailed: failed to decode payload for '"
                        + channelName
                        + ":"
                        + packetName
                        + "'.";
        return isFrameworkDecodeDiagnostic(wireContentType, cause)
                ? new FrameworkPayloadDecodeException(message, cause)
                : new PayloadDecodeDispatchException(message, cause);
    }

    private boolean isFrameworkDecodeDiagnostic(String wireContentType, RuntimeException cause) {
        // A framework rejection, such as an unregistered content type, has no
        // serializer to look up again.
        if (cause instanceof ZLinkFrameworkException || cause instanceof ZLinkJsonDiagnostic) {
            return true;
        }
        ZLinkMessageSerializer selected =
                wireContentType == null
                        ? serializer
                        : ZLinkCodecRegistration.serializerForReceivedContentType(
                                serializer, wireContentType);
        return selected instanceof ZLinkJsonMessageSerializer;
    }

    private String contentTypeFor(Class<?> payloadType) {
        return codecs.contentTypeFor(payloadType);
    }

    private String contentTypeFor(Class<?> payloadType, String wireContentType) {
        return wireContentType == null ? contentTypeFor(payloadType) : wireContentType;
    }

    private <T> T deserializePayload(
            ByteBuffer payload, Class<T> payloadType, String wireContentType) {
        ZLinkMessageSerializer selected =
                wireContentType == null
                        ? serializer
                        : ZLinkCodecRegistration.serializerForReceivedContentType(
                                serializer, wireContentType);
        return ZLinkMessagePayloads.deserialize(selected, payload, payloadType);
    }

    private String routeMeshName(String legacyChannelName) {
        return meshName == null || meshName.isBlank() ? legacyChannelName : meshName;
    }

    @SuppressWarnings("unchecked")
    private <T> CompletionStage<T> invokeWithFilters(
            ZLinkHandlerDispatchKind dispatchKind,
            ZLinkMessageContext context,
            Class<?> handlerType,
            PreparedMethod invocation,
            Object message,
            Runnable beforeHandler,
            Function<Object, T> mapper) {
        if (filterTypes.isEmpty()) {
            var activation = ZLinkHandlerInstanceOwner.openActivation(handlerFactory, handlerType);
            Object handler = ZLinkHandlerInstanceOwner.createSingle(activation, handlerType);
            CompletionStage<T> stage;
            try {
                stage =
                        invokeHandlerCore(
                                handler, invocation, message, context, beforeHandler, mapper);
                if (!isSucceededExactFuture(stage)) {
                    return stage.whenComplete(
                            (ignored, failure) -> {
                                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                            });
                }
            } catch (RuntimeException | Error failure) {
                ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                throw failure;
            }
            try {
                ZLinkHandlerInstanceOwner.closeSingle(activation, handler);
                return stage;
            } catch (Throwable closeFailure) {
                return CompletableFuture.failedFuture(closeFailure);
            }
        }
        Runnable release = ZLinkApplicationJobContext.captureRelease();
        Runnable handlerStart =
                () -> {
                    release.run();
                    if (beforeHandler != null) beforeHandler.run();
                };
        return withDispatchHandlers(
                        handlers -> {
                            var filterContext =
                                    new DefaultHandlerFilterContext(context, dispatchKind);
                            return ZLinkFilterPipeline.invoke(
                                            filterTypes,
                                            handlers,
                                            filterContext,
                                            () ->
                                                    invokeHandlerCore(
                                                            handlerType,
                                                            invocation,
                                                            handlers,
                                                            message,
                                                            context,
                                                            handlerStart))
                                    .thenApply(
                                            result -> {
                                                if (!result.handlerInvoked()
                                                        && (filterContext.dispatchKind()
                                                                        == ZLinkHandlerDispatchKind
                                                                                .CHANNEL_REQUEST
                                                                || filterContext.dispatchKind()
                                                                        == ZLinkHandlerDispatchKind
                                                                                .NODE_DIRECT_REQUEST)) {
                                                    throw new ZLinkFrameworkException(
                                                            ZLinkFrameworkErrorKind.REJECTED,
                                                            "A handler filter rejected '"
                                                                    + filterContext.packetName()
                                                                    + "'.");
                                                }
                                                Object value = result.value();
                                                return mapper == null
                                                        ? (T) value
                                                        : mapper.apply(value);
                                            });
                        })
                .whenComplete((ignored, failure) -> release.run());
    }

    private static CompletionStage<Object> invokeHandlerCore(
            Class<?> handlerType,
            PreparedMethod invocation,
            ZLinkHandlerInstanceOwner handlers,
            Object message,
            ZLinkMessageContext context,
            Runnable beforeHandler) {
        try {
            return invokeHandlerCore(
                    handlers.instance(handlerType),
                    invocation,
                    message,
                    context,
                    beforeHandler,
                    null);
        } catch (RuntimeException ex) {
            return CompletableFuture.failedFuture(ex);
        }
    }

    /**
     * Whether the value can be consumed in place instead of through a dependent stage. Failed and
     * cancelled futures are excluded: only {@link CompletableFuture} knows how it wraps their
     * exception for a dependent stage.
     */
    static boolean isSucceededExactFuture(CompletionStage<?> stage) {
        return stage.getClass() == CompletableFuture.class
                && ((CompletableFuture<?>) stage).state() == Future.State.SUCCESS;
    }

    private static <T> CompletionStage<T> invokeHandlerCore(
            Object handler,
            PreparedMethod invocation,
            Object message,
            ZLinkMessageContext context,
            Runnable beforeHandler,
            Function<Object, T> mapper) {
        try {
            ZLinkApplicationJobContext.beforeFirstApplicationInstruction();
            if (beforeHandler != null) beforeHandler.run();
            return invocation.invokeMapped(mapper, handler, message, context);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    private <T> CompletionStage<T> withDispatchHandlers(
            Function<ZLinkHandlerInstanceOwner, CompletionStage<T>> operation) {
        ZLinkHandlerInstanceOwner handlers = new ZLinkHandlerInstanceOwner(handlerFactory);
        try {
            return operation.apply(handlers).whenComplete((ignored, error) -> handlers.close());
        } catch (RuntimeException error) {
            handlers.close();
            throw error;
        }
    }
}
