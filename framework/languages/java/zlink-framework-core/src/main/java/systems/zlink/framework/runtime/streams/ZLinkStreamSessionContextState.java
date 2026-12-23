package systems.zlink.framework.runtime.streams;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.actors.ZLinkSessionActorsRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendStreamSocket;
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls;
import systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.metrics.ZLinkRuntimeMetrics;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.streams.ZLinkStreamErrorPayload;
import systems.zlink.framework.streams.ZLinkConnectTokens;
import systems.zlink.framework.streams.ZLinkSession;
import systems.zlink.framework.streams.ZLinkSessionActor;
import systems.zlink.framework.streams.ZLinkSessionActors;
import systems.zlink.framework.streams.ZLinkSessionClient;
import systems.zlink.framework.streams.ZLinkSessionContext;
import systems.zlink.framework.streams.ZLinkSessionDispatchContext;
import systems.zlink.framework.streams.ZLinkStreamCodec;
import systems.zlink.framework.streams.ZLinkStreamCompressionCodec;

import java.time.Duration;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

final class ZLinkStreamSessionContextState implements ZLinkSessionContext {

    private final String sessionId;
    private final ZLinkBackendStreamSocket stream;
    private final RoutingId routingId;
    private final ZLinkSessionActors actors;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkStreamCodec defaultCodec;
    private final ZLinkStreamCompressionCodec compressionCodec;
    private final ZLinkMessageFlowTracer flow;
    private final Supplier<CompletionStage<Void>> closeAction;
    private final BooleanSupplier shutdownForced;
    private final ZLinkSessionSerialExecutor serials;
    private final ZLinkStreamConnectTokenVerification.Session connectTokens;
    private final ConcurrentHashMap<String, ZLinkStreamHeader> requestHeadersByFlow =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<ZLinkStreamHeader, Boolean> claimedReplyHeaders =
            new ConcurrentHashMap<>();
    private final ConcurrentHashMap<RequestIdentity, ZLinkStreamAuthenticationAdmission.Lease>
            authenticationRequests = new ConcurrentHashMap<>();
    private final Set<ReplyAttempt> replyAttempts = ConcurrentHashMap.newKeySet();
    private final AtomicBoolean replyRetriesClosed = new AtomicBoolean();

    ZLinkStreamSessionContextState(
            String streamNodeName,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkSessionActors actors,
            ZLinkMessageSerializer serializer,
            ZLinkStreamCodec defaultCodec,
            ZLinkStreamCompressionCodec compressionCodec,
            ZLinkMessageFlowTracer flow,
            Supplier<CompletionStage<Void>> closeAction) {
        this(
                streamNodeName,
                stream,
                routingId,
                actors,
                serializer,
                defaultCodec,
                compressionCodec,
                flow,
                closeAction,
                () -> false,
                null);
    }

    ZLinkStreamSessionContextState(
            String streamNodeName,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkSessionActors actors,
            ZLinkMessageSerializer serializer,
            ZLinkStreamCodec defaultCodec,
            ZLinkStreamCompressionCodec compressionCodec,
            ZLinkMessageFlowTracer flow,
            Supplier<CompletionStage<Void>> closeAction,
            BooleanSupplier shutdownForced,
            ZLinkSessionSerialExecutor serials) {
        this(
                streamNodeName,
                stream,
                routingId,
                actors,
                serializer,
                defaultCodec,
                compressionCodec,
                flow,
                closeAction,
                shutdownForced,
                serials,
                null);
    }

    ZLinkStreamSessionContextState(
            String streamNodeName,
            ZLinkBackendStreamSocket stream,
            RoutingId routingId,
            ZLinkSessionActors actors,
            ZLinkMessageSerializer serializer,
            ZLinkStreamCodec defaultCodec,
            ZLinkStreamCompressionCodec compressionCodec,
            ZLinkMessageFlowTracer flow,
            Supplier<CompletionStage<Void>> closeAction,
            BooleanSupplier shutdownForced,
            ZLinkSessionSerialExecutor serials,
            ZLinkStreamConnectTokenVerification verification) {
        this.sessionId = streamNodeName + ":" + routingId;
        this.stream = stream;
        this.routingId = routingId;
        this.actors = actors;
        this.serializer = serializer;
        this.defaultCodec = defaultCodec;
        this.compressionCodec = compressionCodec;
        this.flow = flow;
        this.closeAction = Objects.requireNonNull(closeAction, "closeAction");
        this.shutdownForced = shutdownForced;
        this.serials = serials;
        this.connectTokens =
                verification == null
                        ? null
                        : verification
                        .new Session(
                                () ->
                                        replyRetriesClosed.get()
                                                || (serials != null && serials.admissionSealed())
                                                || shutdownForced.getAsBoolean());
        if (actors instanceof ZLinkSessionActorsRuntime relayRuntime) {
            relayRuntime.observeReplyAcceptance(this::replyAccepted);
            if (connectTokens != null) relayRuntime.guardAuthenticationBind(connectTokens::bind);
        }
    }

    @Override
    public String sessionId() {
        return sessionId;
    }

    @Override
    public Optional<RoutingId> routingId() {
        return Optional.of(routingId);
    }

    @Override
    public Optional<String> localAddr() {
        return Optional.empty();
    }

    @Override
    public Optional<String> remoteAddr() {
        return Optional.empty();
    }

    @Override
    public ZLinkSessionClient client() {
        return new ZLinkStreamSessionClient(this, serializer, defaultCodec, compressionCodec, flow);
    }

    @Override
    public ZLinkSessionActors actors() {
        if (actors == null) {
            throw new ZLinkConfigurationException("stream node is not attached to a session relay");
        }
        return actors;
    }

    @Override
    public ZLinkConnectTokens connectTokens() {
        return connectTokens == null ? ZLinkSessionContext.super.connectTokens() : connectTokens;
    }

    CompletionStage<Void> notifyBoundActorsDisconnected(
            CompletionStage<Void> acceptedPackets,
            Duration timeout,
            CompletableFuture<Void> forcedStop) {
        if (actors instanceof ZLinkSessionActorsRuntime runtime) {
            return runtime.notifyDisconnectedAll(acceptedPackets, timeout, forcedStop);
        }
        return CompletableFuture.completedFuture(null);
    }

    /**
     * Returns the reservation of an authentication the connection did not outlive, or null. The
     * caller passes it to {@link #releaseToken} once the connection's Actor binds are undone.
     */
    ZLinkStreamConnectTokenVerification.Reservation closeReplyRetries() {
        if (!replyRetriesClosed.compareAndSet(false, true)) {
            return null;
        }
        var reservation = connectTokens == null ? null : connectTokens.finish(null, false);
        authenticationRequests.forEach(
                (request, lease) ->
                        finishAuthenticationRequest(
                                request.header(), ZLinkTerminalWinner.Cause.CANCELLATION));
        for (ReplyAttempt attempt : replyAttempts) {
            attempt.cancel();
        }
        return reservation;
    }

    void releaseToken(ZLinkStreamConnectTokenVerification.Reservation reservation) {
        if (reservation != null) connectTokens.release(reservation);
    }

    void trackAuthenticationRequest(
            ZLinkStreamHeader header, ZLinkStreamAuthenticationAdmission.Lease lease) {
        authenticationRequests.put(new RequestIdentity(header), lease);
        if (replyRetriesClosed.get()) {
            finishAuthenticationRequest(header, ZLinkTerminalWinner.Cause.CANCELLATION);
        }
    }

    void finishAuthenticationRequest(ZLinkStreamHeader header, ZLinkTerminalWinner.Cause cause) {
        if (authenticationRequests.isEmpty()) {
            return;
        }
        var request = new RequestIdentity(header);
        var lease = authenticationRequests.get(request);
        if (lease != null) {
            lease.finish(cause);
            authenticationRequests.remove(request, lease);
        }
    }

    private record RequestIdentity(ZLinkStreamHeader header) {
        @Override
        public boolean equals(Object other) {
            return other instanceof RequestIdentity request && header == request.header;
        }

        @Override
        public int hashCode() {
            return System.identityHashCode(header);
        }
    }

    CompletionStage<Void> applyRelocationRouteCommand(
            ZLinkServiceM6BWireCodec.SessionRelocationRoute command) {
        if (!(actors instanceof ZLinkSessionActorsRuntime runtime)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("Session is not attached to Actor routing"));
        }
        return runtime.applyRelocationRouteCommand(command);
    }

    CompletionStage<ZLinkServiceM6BWireCodec.SessionRelocationSealed> applyRelocationSealCommand(
            ZLinkServiceM6BWireCodec.SessionRelocationSeal command) {
        if (!(actors instanceof ZLinkSessionActorsRuntime runtime)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException("Session is not attached to Actor routing"));
        }
        return runtime.applyRelocationSealCommand(command);
    }

    @Override
    public CompletionStage<Void> close() {
        return shutdownForced.getAsBoolean()
                ? CompletableFuture.completedFuture(null)
                : closeAction.get();
    }

    ZLinkSessionSerialExecutor serials() {
        return serials;
    }

    CompletionStage<Void> sendAsync(ZLinkStreamHeader header, List<Message> parts) {
        return sendAsync(header, parts, -1);
    }

    CompletionStage<Void> sendAsync(ZLinkStreamHeader header, List<Message> parts, int channel) {
        if (channel >= 0 && awaitingConnectTokenBind()) {
            ZLinkRuntimeMetrics.recordUnreliableStreamDrop("stale_binding");
            return CompletableFuture.completedFuture(null);
        }
        return submitTransport(
                () ->
                        channel < 0
                                ? stream.sendAsync(routingId, header, parts)
                                : stream.sendUnreliableAsync(routingId, header, parts, channel, 0));
    }

    /** Decides for both directions whether the session may exchange unreliable messages yet. */
    private boolean awaitingConnectTokenBind() {
        return connectTokens != null && connectTokens.awaitingBind();
    }

    CompletionStage<Void> replyAsync(ZLinkStreamHeader header, List<Message> parts) {
        return submitTransport(() -> stream.replyAsync(routingId, header, parts));
    }

    private CompletionStage<Void> submitTransport(Supplier<CompletionStage<Void>> submit) {
        return shutdownForced.getAsBoolean()
                ? ZLinkOneWayCalls.oneWayStatus(ZLinkOneWayCalls.SHUTDOWN)
                : submit.get();
    }

    CompletionStage<Void> dispatchStage(
            ZLinkStreamHeader header, ZLinkMessage payload, ZLinkSession session) {
        return dispatchStage(header, payload, session, false);
    }

    CompletionStage<Void> dispatchStage(
            ZLinkStreamHeader header,
            ZLinkMessage payload,
            ZLinkSession session,
            boolean authenticationDispatch) {
        return dispatchStage(header, () -> payload, session, authenticationDispatch, -1);
    }

    CompletionStage<Void> dispatchStage(
            ZLinkStreamHeader header,
            Supplier<ZLinkMessage> decodePayload,
            ZLinkSession session,
            boolean authenticationDispatch,
            int udpGeneration) {
        Optional<ZLinkSessionActor> boundActor =
                actors instanceof ZLinkSessionActorsRuntime runtime
                        ? header.actorSlot()
                                .flatMap(slot -> runtime.findBySlot(slot, udpGeneration))
                        : Optional.empty();
        if (udpGeneration >= 0
                && (awaitingConnectTokenBind()
                        || (header.actorSlot().isPresent()
                                ? boundActor.isEmpty()
                                : udpGeneration != 0))) {
            ZLinkRuntimeMetrics.recordUnreliableStreamDrop("stale_binding");
            return CompletableFuture.completedFuture(null);
        }
        if (header.actorSlot().isPresent() && boundActor.isEmpty()) {
            return rejectStaleActorSlot(header);
        }
        ZLinkMessage payload = decodePayload.get();
        ZLinkFlowContext.State dispatchFlow = ZLinkFlowContext.current();
        if (header.requestSequence().isPresent()) {
            String dispatchKey =
                    dispatchFlow == null
                            ? "request:" + header.requestSequence().orElseThrow()
                            : dispatchFlow.flowId();
            requestHeadersByFlow.put(dispatchKey, header);
        }
        ZLinkSessionDispatchContext dispatch =
                new ZLinkSessionDispatchContext(
                        header.name(),
                        applicationMetadataSnapshot(header.metadata()),
                        header.requestSequence().isPresent(),
                        boundActor.orElse(null));
        if (authenticationDispatch && connectTokens != null) connectTokens.begin(header);
        CompletionStage<Void> stage;
        ZLinkSessionActorsRuntime relayRuntime =
                actors instanceof ZLinkSessionActorsRuntime runtime ? runtime : null;
        try {
            if (relayRuntime != null) relayRuntime.enterRelayDispatch(dispatch, header);
            try {
                stage =
                        Objects.requireNonNull(
                                session.onDispatch(dispatch, payload), "session onDispatch result");
            } finally {
                if (relayRuntime != null) relayRuntime.exitRelayDispatch();
            }
        } catch (RuntimeException | Error failure) {
            stage = CompletableFuture.failedFuture(failure);
        }
        CompletableFuture<Void> result = new CompletableFuture<>();
        stage.whenComplete(
                (ignored, error) -> {
                    if (relayRuntime != null) relayRuntime.exitRelayDispatch(dispatch);
                    completeDispatch(header, error, result);
                });
        return result;
    }

    private static Map<String, String> applicationMetadataSnapshot(Map<String, String> metadata) {
        Map<String, String> application = new HashMap<>();
        metadata.forEach(
                (key, value) -> {
                    if (!ZLinkReservedMetadataKey.isReserved(key)) application.put(key, value);
                });
        return application;
    }

    private CompletionStage<Void> rejectStaleActorSlot(ZLinkStreamHeader header) {
        if (header.requestSequence().isPresent()) {
            ZLinkFrameworkException error =
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            "Actor slot is not a current binding");
            traceDispatchError(header, error, ZLinkDispatchErrorReason.STALE_TARGET);
            return sendErrorReply(header, error);
        }
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.begin(ZLinkMessageFlowOutcome.DROPPED);
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.DROPPED,
                            ZLinkDispatchErrorSurface.STREAM_SESSION,
                            ZLinkDispatchMessageKind.SEND,
                            header.packetName(),
                            null,
                            null,
                            ZLinkStreamCorrelations.forTrace(header),
                            null,
                            null,
                            null,
                            null,
                            ZLinkDispatchErrorReason.STALE_TARGET,
                            null,
                            null,
                            null,
                            header.flowId().orElse(null),
                            header.flowOrigin().orElse(null)));
        }
        return CompletableFuture.completedFuture(null);
    }

    void traceStreamReplied(ZLinkStreamHeader requestHeader) {
        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.TracePoint tracePoint =
                flow.begin(ZLinkMessageFlowOutcome.REPLIED);
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                                    ZLinkMessageFlowOutcome.REPLIED,
                                    ZLinkDispatchErrorSurface.STREAM_SESSION,
                                    ZLinkDispatchMessageKind.REQUEST,
                                    requestHeader.packetName(),
                                    null,
                                    null,
                                    ZLinkStreamCorrelations.forTrace(requestHeader),
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    requestHeader.flowId().orElse(null),
                                    requestHeader.flowOrigin().orElse(null))
                            .withStreamSessionId(routingId.toHex()));
        }
    }

    Optional<ZLinkStreamHeader> currentDispatchHeader() {
        ZLinkFlowContext.State flow = ZLinkFlowContext.current();
        if (flow != null) {
            ZLinkStreamHeader header = requestHeadersByFlow.get(flow.flowId());
            if (header != null) {
                return Optional.of(header);
            }
        }
        if (requestHeadersByFlow.size() == 1) {
            var single = requestHeadersByFlow.values().iterator();
            if (single.hasNext()) {
                return Optional.of(single.next());
            }
        }
        return Optional.empty();
    }

    boolean claimReplyHeader(ZLinkStreamHeader header) {
        return claimedReplyHeaders.putIfAbsent(header, Boolean.TRUE) == null;
    }

    private void completeDispatch(
            ZLinkStreamHeader header, Throwable error, CompletableFuture<Void> result) {
        var failed = connectTokens == null ? null : connectTokens.finish(header, error == null);
        if (failed == null) {
            settleDispatch(header, error, result);
            return;
        }
        // The connection stays open and unauthenticated. Only this authentication could bind on
        // it, so every bind goes, before the token is usable again and the client has its error.
        List<ZLinkSessionActor> bound = actors == null ? List.of() : actors.bound();
        CompletableFuture.allOf(
                        bound.stream()
                                .map(ZLinkSessionActor::notifyDisconnected)
                                .map(CompletionStage::toCompletableFuture)
                                .toArray(CompletableFuture<?>[]::new))
                .whenComplete(
                        (ignored, unbindError) -> {
                            releaseToken(failed);
                            settleDispatch(header, error, result);
                        });
    }

    private void settleDispatch(
            ZLinkStreamHeader header, Throwable error, CompletableFuture<Void> result) {
        finishAuthenticationRequest(
                header,
                error == null
                        ? ZLinkTerminalWinner.Cause.RESPONSE
                        : ZLinkTerminalWinner.Cause.FAILURE);
        requestHeadersByFlow.entrySet().removeIf(entry -> entry.getValue() == header);
        claimedReplyHeaders.remove(header);
        if (shutdownForced.getAsBoolean()) {
            result.completeExceptionally(
                    ZLinkOneWayCalls.failureForStatus(ZLinkOneWayCalls.SHUTDOWN));
            return;
        }
        if (error != null) {
            completeDispatchError(header, error, result);
            return;
        }
        systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer.TracePoint tracePoint =
                header.requestSequence().isEmpty()
                        ? flow.begin(ZLinkMessageFlowOutcome.COMPLETED)
                        : null;
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                                    ZLinkMessageFlowOutcome.COMPLETED,
                                    ZLinkDispatchErrorSurface.STREAM_SESSION,
                                    ZLinkDispatchMessageKind.SEND,
                                    header.packetName(),
                                    null,
                                    null,
                                    header.correlationId().orElse(null),
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    null,
                                    header.flowId().orElse(null),
                                    header.flowOrigin().orElse(null))
                            .withStreamSessionId(routingId.toHex()));
        }
        result.complete(null);
    }

    private void completeDispatchError(
            ZLinkStreamHeader header, Throwable error, CompletableFuture<Void> result) {
        traceDispatchError(header, error);
        if (header.requestSequence().isEmpty()) {
            result.completeExceptionally(error);
            return;
        }
        sendErrorReply(header, error)
                .whenComplete(
                        (ignored, sendError) -> {
                            if (sendError != null) {
                                result.completeExceptionally(sendError);
                            } else {
                                result.complete(null);
                            }
                        });
    }

    void traceShutdown(ZLinkStreamHeader header, Throwable error) {
        if (unwrap(error) instanceof ZLinkFrameworkException failure
                && failure.kind() == ZLinkFrameworkErrorKind.SHUTTING_DOWN) {
            traceDispatchError(header, failure, ZLinkDispatchErrorReason.SHUTDOWN);
        }
    }

    private void traceDispatchError(ZLinkStreamHeader header, Throwable error) {
        traceDispatchError(header, error, ZLinkDispatchErrorReason.HANDLER_EXCEPTION);
    }

    private void traceDispatchError(
            ZLinkStreamHeader header, Throwable error, ZLinkDispatchErrorReason reason) {
        traceDispatchError(flow, routingId, header, error, reason);
    }

    static void traceDispatchError(
            ZLinkMessageFlowTracer flow,
            RoutingId routingId,
            ZLinkStreamHeader header,
            Throwable error,
            ZLinkDispatchErrorReason reason) {
        ZLinkMessageFlowTracer.TracePoint tracePoint = flow.beginDispatchError();
        if (tracePoint == null) {
            return;
        }
        Throwable actual = unwrap(error);
        ZLinkMessageFlowEvent event =
                ZLinkMessageFlowEvent.dispatchError(
                        ZLinkDispatchErrorSurface.STREAM_SESSION,
                        header.requestSequence().isPresent()
                                ? ZLinkDispatchMessageKind.REQUEST
                                : ZLinkDispatchMessageKind.SEND,
                        header.packetName(),
                        null,
                        null,
                        ZLinkStreamCorrelations.forTrace(header),
                        null,
                        null,
                        null,
                        reason,
                        header.requestSequence().isPresent()
                                ? ZLinkDispatchErrorAction.REPLY_ERROR
                                : ZLinkDispatchErrorAction.DROP,
                        actual.getClass().getName(),
                        actual.getMessage());
        if (header.flowId().isPresent() && header.flowOrigin().isPresent()) {
            event =
                    event.withFlow(
                            header.flowId().orElseThrow(), header.flowOrigin().orElseThrow());
        }
        tracePoint.trace(event.withStreamSessionId(routingId.toHex()));
    }

    CompletionStage<Void> sendErrorReply(ZLinkStreamHeader requestHeader, Throwable error) {
        if (connectTokens != null) connectTokens.reject(requestHeader);
        try (Message payload = Message.from(ZLinkStreamErrorPayload.encode(error))) {
            ZLinkStreamHeader replyHeader =
                    ZLinkStreamHeader.createErrorResponse(
                            requestHeader, requestHeader.packetName());
            return submitReplyAsync(replyHeader, payload.toByteArray())
                    .thenRun(() -> replyAccepted(requestHeader));
        }
    }

    void replyAccepted(ZLinkStreamHeader requestHeader) {
        finishAuthenticationRequest(requestHeader, ZLinkTerminalWinner.Cause.RESPONSE);
    }

    private CompletionStage<Void> submitReplyAsync(
            ZLinkStreamHeader replyHeader, byte[] payloadBytes) {
        ReplyAttempt attempt = new ReplyAttempt(replyHeader, payloadBytes);
        replyAttempts.add(attempt);
        attempt.run();
        return attempt.completion;
    }

    private final class ReplyAttempt implements Runnable {
        private final ZLinkStreamHeader replyHeader;
        private final byte[] payloadBytes;
        private final CompletableFuture<Void> completion = new CompletableFuture<>();
        private final systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner
                terminal =
                        new systems.zlink.framework.runtime.internal.completion
                                .ZLinkTerminalWinner();
        private volatile CompletableFuture<Void> physicalTerminal;

        private ReplyAttempt(ZLinkStreamHeader replyHeader, byte[] payloadBytes) {
            this.replyHeader = replyHeader;
            this.payloadBytes = payloadBytes;
        }

        @Override
        public void run() {
            if (terminal.isTerminal()) {
                return;
            }
            if (replyRetriesClosed.get()) {
                cancel();
                return;
            }
            Message payload = Message.from(payloadBytes);
            CompletionStage<Void> submitted;
            try {
                submitted = replyAsync(replyHeader, List.of(payload));
            } catch (RuntimeException failure) {
                payload.close();
                completeExceptionally(failure);
                return;
            }
            physicalTerminal = submitted.toCompletableFuture();
            submitted.whenComplete(
                    (ignored, failure) -> {
                        payload.close();
                        if (failure == null) {
                            complete();
                        } else {
                            completeExceptionally(unwrap(failure));
                        }
                    });
            if (replyRetriesClosed.get()) {
                cancel();
            }
        }

        private void cancel() {
            CompletableFuture<Void> current = physicalTerminal;
            if (current != null) {
                current.cancel(false);
            }
            completeExceptionally(
                    new CancellationException(
                            "STREAM runtime closed before the error reply was admitted"));
        }

        private void complete() {
            if (!terminal.tryWin(
                    systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner.Cause
                            .RESPONSE)) {
                return;
            }
            replyAttempts.remove(this);
            completion.complete(null);
        }

        private void completeExceptionally(Throwable failure) {
            if (!terminal.tryWin(terminalCause(failure))) {
                return;
            }
            replyAttempts.remove(this);
            completion.completeExceptionally(failure);
        }

        private systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner.Cause
                terminalCause(Throwable failure) {
            if (failure instanceof CancellationException) {
                return systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner.Cause
                        .CANCELLATION;
            }
            if (failure instanceof ZLinkFrameworkException frameworkFailure
                    && frameworkFailure.kind() == ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED) {
                return systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner.Cause
                        .TIMEOUT;
            }
            return systems.zlink.framework.runtime.internal.completion.ZLinkTerminalWinner.Cause
                    .FAILURE;
        }
    }

    private static Throwable unwrap(Throwable error) {
        Throwable current = error;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
