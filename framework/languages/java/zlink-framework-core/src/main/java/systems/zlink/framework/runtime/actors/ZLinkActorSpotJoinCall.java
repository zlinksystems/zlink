package systems.zlink.framework.runtime.actors;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkRequestException;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.actors.ZLinkActorJoinCall;
import systems.zlink.framework.actors.ZLinkActorJoinCompletion;
import systems.zlink.framework.actors.ZLinkActorJoinOperationId;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorRef;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalSpotNode;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorAction;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorReason;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchErrorSurface;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkDispatchMessageKind;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowEvent;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkMessageFlowOutcome;
import systems.zlink.framework.runtime.internal.json.ZLinkFrameworkJsonProfile;
import systems.zlink.framework.runtime.internal.relocation.ZLinkActorJoinRelocationPort;
import systems.zlink.framework.runtime.internal.relocation.ZLinkSourcePreservedException;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.spots.SpotHandle;
import systems.zlink.framework.spots.SpotHandleResolver;
import systems.zlink.framework.spots.ZLinkSpot;

import java.time.Duration;
import java.util.List;
import java.util.Objects;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Function;

final class ZLinkActorSpotJoinCall implements ZLinkActorJoinCall {
    private static final String CANONICAL_ACTOR_JOIN_PACKET_NAME = "ZLinkFrameworkActorJoinRequest";
    private final ZLinkActorRuntime.DefaultActorContext context;
    private final String spotId;
    private final Request request;
    private final Duration timeout;
    private final Services services;
    private final String internalRouteChannel;
    private final RoutingId internalTargetNode;
    private final Function<Duration, CompletionStage<SpotTransportAddress>> explicitTarget;
    private final boolean entryTarget;
    private AtomicBoolean deferred = new AtomicBoolean();
    //  Set only on the bounded call executing a deferred Join: the handle to
    //  the mailbox-barrier turn that is active while the Join runs.
    private ZLinkSerialExecutionQueue.ActiveTurnSealHandle deferredActiveTurnSeal;

    ZLinkActorSpotJoinCall(
            ZLinkActorRuntime.DefaultActorContext context,
            String spotId,
            Request request,
            Duration timeout,
            Services services) {
        this.context = context;
        this.spotId = spotId;
        this.request = request;
        this.timeout = timeout;
        this.services = services;
        this.internalRouteChannel = null;
        this.internalTargetNode = null;
        this.explicitTarget = null;
        this.entryTarget = false;
    }

    ZLinkActorSpotJoinCall(
            ZLinkActorRuntime.DefaultActorContext context,
            String spotId,
            Request request,
            Duration timeout,
            Services services,
            boolean entryTarget) {
        this.context = context;
        this.spotId = spotId;
        this.request = request;
        this.timeout = timeout;
        this.services = services;
        this.internalRouteChannel = null;
        this.internalTargetNode = null;
        this.explicitTarget = null;
        this.entryTarget = entryTarget;
    }

    ZLinkActorSpotJoinCall(
            ZLinkActorRuntime.DefaultActorContext context,
            String routeChannel,
            RoutingId targetNode,
            Request request,
            Duration timeout,
            Services services) {
        this.context = context;
        this.spotId = targetNode.toString();
        this.request = request;
        this.timeout = timeout;
        this.services = services;
        this.internalRouteChannel = routeChannel;
        this.internalTargetNode = targetNode;
        this.explicitTarget = null;
        this.entryTarget = true;
    }

    ZLinkActorSpotJoinCall(
            ZLinkActorRuntime.DefaultActorContext context,
            Function<Duration, CompletionStage<SpotTransportAddress>> target,
            Request request,
            Duration timeout,
            Services services,
            boolean entryTarget) {
        this.context = context;
        this.spotId = "";
        this.request = request;
        this.timeout = timeout;
        this.services = services;
        this.internalRouteChannel = null;
        this.internalTargetNode = null;
        this.explicitTarget = target;
        this.entryTarget = entryTarget;
    }

    @Override
    public ZLinkActorJoinCall timeout(Duration timeout) {
        if (timeout == null || timeout.isNegative() || timeout.isZero()) {
            throw new ZLinkConfigurationException("timeout must be positive");
        }
        ZLinkActorSpotJoinCall configured =
                internalRouteChannel != null
                        ? new ZLinkActorSpotJoinCall(
                                context,
                                internalRouteChannel,
                                internalTargetNode,
                                request,
                                timeout,
                                services)
                        : explicitTarget != null
                                ? new ZLinkActorSpotJoinCall(
                                        context,
                                        explicitTarget,
                                        request,
                                        timeout,
                                        services,
                                        entryTarget)
                                : new ZLinkActorSpotJoinCall(
                                        context, spotId, request, timeout, services, entryTarget);
        configured.deferred = deferred;
        return configured;
    }

    @Override
    public void defer() {
        if (!deferred.compareAndSet(false, true)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "Actor join call was already deferred");
        }
        if (!context.tryClaimDeferredJoin(deferred)) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.UNAVAILABLE,
                    "Actor already has a pending membership transition");
        }
        // Set when the barrier turn starts, before the Join that it owns.
        var barrierTurn = new AtomicReference<ZLinkActorCallbackTurn>();
        var barrierSeal = new AtomicReference<ZLinkSerialExecutionQueue.ActiveTurnSealHandle>();
        try {
            // The claim comes first. Host relocation refuses Joins before it waits for the claimed
            // ones, so it waits for every Join that passes this check.
            services.actors().requireDeferredJoinRegistration(context);
            validateTimeout(timeout);
            long deadline = saturatedDeadline(services.nanoTime().getAsLong(), timeout.toNanos());
            ZLinkActorJoinOperationId operationId = newOperationId();
            ZLinkDeferredActorJoinScope.registerWithActorBarrier(
                    services.actors().deferredJoinRuntimeScope(),
                    services.actors().deferredJoinIncarnation(context),
                    context.actorRef().actorId(),
                    deadline,
                    () ->
                            executeDeferred(
                                    operationId, deadline, barrierTurn.get(), barrierSeal.get()),
                    operation ->
                            services.actors()
                                    .submitDeferredJoinBarrier(
                                            context.actorRef().actorId(),
                                            () -> {
                                                barrierTurn.set(new ZLinkActorCallbackTurn());
                                                barrierSeal.set(
                                                        ZLinkSerialExecutionQueue
                                                                .captureCurrentActiveTurnSealHandle()
                                                                .orElse(null));
                                                return operation.get();
                                            }),
                    () -> context.releaseDeferredJoin(deferred));
        } catch (RuntimeException error) {
            context.releaseDeferredJoin(deferred);
            throw error;
        }
    }

    CompletionStage<ZLinkActorJoinOutcome> execute() {
        return execute(
                newOperationId(),
                saturatedDeadline(services.nanoTime().getAsLong(), timeout.toNanos()));
    }

    CompletionStage<ZLinkActorJoinOutcome> execute(ZLinkActorJoinOperationId operationId) {
        return execute(
                operationId, saturatedDeadline(services.nanoTime().getAsLong(), timeout.toNanos()));
    }

    CompletionStage<ZLinkActorJoinOutcome> execute(
            ZLinkActorJoinOperationId operationId, long deadlineNanos) {
        Objects.requireNonNull(operationId, "operationId");
        rejectSameGateWait();
        Duration remaining = remainingTimeout(deadlineNanos, services.nanoTime().getAsLong());
        if (remaining == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Actor join deadline elapsed before admission"));
        }
        return services.actors()
                .awaitActorTargetPublication(context.meshName(), context.actorRef(), deadlineNanos)
                .thenCompose(ignored -> executeAfterPredecessor(operationId, deadlineNanos));
    }

    private CompletionStage<ZLinkActorJoinOutcome> executeAfterPredecessor(
            ZLinkActorJoinOperationId operationId, long deadlineNanos) {
        Duration remaining = remainingTimeout(deadlineNanos, services.nanoTime().getAsLong());
        if (remaining == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Actor join deadline elapsed at predecessor gate"));
        }
        traceJoinSent();
        Message requestPart = Message.from(request.body());
        CompletionStage<ZLinkActorJoinOutcome> joined =
                resolveJoinTarget(remaining)
                        .thenCompose(
                                target -> {
                                    if (target.authorityState()
                                            == ZLinkServiceAuthorityPayloadCodec.State.CLOSING) {
                                        throw ZLinkFrameworkErrorOrigin.closingSpot();
                                    }
                                    if (target.targetNodeRid()
                                            .equals(context.actorRef().nodeRid())) {
                                        return services.actors()
                                                .joinLocalActor(
                                                        context.actor(),
                                                        target.spotId(),
                                                        requestPart,
                                                        request.contentType(),
                                                        deadlineNanos)
                                                .thenApply(
                                                        result ->
                                                                ZLinkActorJoinResults.decode(
                                                                        result,
                                                                        context.actorRef(),
                                                                        context.meshName()));
                                    }
                                    return services.actors()
                                            .isActorRelocationDisabled(
                                                    context.actorRef().actorId(),
                                                    context.meshName())
                                            .thenCompose(
                                                    disabled -> {
                                                        if (disabled) {
                                                            throw new ZLinkFrameworkException(
                                                                    ZLinkFrameworkErrorKind
                                                                            .REJECTED,
                                                                    "Actor relocation policy"
                                                                            + " forbids cross-node"
                                                                            + " relocation");
                                                        }
                                                        return joinRemoteSpot(
                                                                target,
                                                                requestPart,
                                                                operationId,
                                                                deadlineNanos,
                                                                remaining);
                                                    });
                                })
                        .whenComplete((result, failure) -> requestPart.close())
                        .whenComplete((result, failure) -> traceJoinReplyReceived(failure));
        return manage(
                services.remoteAddressResolver() == null
                        ? joined
                        : services.remoteAddressResolver().observeTerminal(spotId, joined));
    }

    private CompletionStage<ZLinkActorJoinOutcome> startDeferred(
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos,
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle barrierSeal) {
        Duration remaining = remainingTimeout(deadlineNanos, services.nanoTime().getAsLong());
        if (remaining == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Actor join deadline elapsed at activation"));
        }
        ZLinkActorSpotJoinCall bounded = (ZLinkActorSpotJoinCall) timeout(remaining);
        //  This runs as the deferred-Join mailbox barrier's own turn. Bind
        //  the active turn captured when that barrier started so canonical
        //  source preparation can seal it directly even if activation resumed
        //  on another thread; reserving another lifecycle boundary from inside
        //  this operation would queue behind this very turn and deadlock.
        bounded.deferredActiveTurnSeal = barrierSeal;
        return ZLinkSerialExecutionQueue.yieldCurrent(bounded.execute(operationId, deadlineNanos));
    }

    CompletionStage<Void> executeDeferred(
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos,
            ZLinkActorCallbackTurn barrierTurn,
            ZLinkSerialExecutionQueue.ActiveTurnSealHandle barrierSeal) {
        // A deferred Join is an infrastructure/lifecycle operation. It must
        // not inherit the application execution context of the handler that
        // registered it; otherwise a synchronous barrier activation can make
        // the Join's own same-Actor wait look like a forbidden application
        // wait.
        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterApplicationExecution(null)) {
            CompletionStage<ZLinkActorJoinOutcome> started;
            try {
                started = startDeferred(operationId, deadlineNanos, barrierSeal);
            } catch (RuntimeException failure) {
                started = CompletableFuture.failedFuture(failure);
            }
            return started.handle(
                            (result, error) -> {
                                if (error != null) {
                                    Throwable cause = unwrap(error);
                                    var kind = completionFailureKind(cause);
                                    var failed =
                                            new ZLinkActorJoinCompletion.Failed(operationId, kind);
                                    return barrierTurn.run(
                                            () ->
                                                    services.actors()
                                                            .deliverActorJoinCompletion(
                                                                    context,
                                                                    failed,
                                                                    () ->
                                                                            traceJoinFailed(
                                                                                    kind, cause)));
                                }
                                if (result instanceof ZLinkActorJoinOutcome.Relayed relayed) {
                                    return finishRelayedCompletion(
                                            operationId, relayed, barrierTurn);
                                }
                                if (result instanceof ZLinkActorJoinOutcome.Accepted accepted) {
                                    // A Leave from OnJoinedActor commits before Entry's callback
                                    // finishes (§4.1). Keep this Join's mailbox barrier until both
                                    // callbacks finish, without delaying delivery of Accepted.
                                    var callback =
                                            notifyCompletion(
                                                    new ZLinkActorJoinCompletion.Accepted(
                                                            operationId,
                                                            accepted.actor(),
                                                            accepted.reply()),
                                                    barrierTurn);
                                    return callback.thenCompose(
                                            done -> awaitMoveCompletionInBarrier());
                                }
                                ZLinkActorJoinOutcome.Rejected rejected =
                                        (ZLinkActorJoinOutcome.Rejected) result;
                                return notifyCompletion(
                                        new ZLinkActorJoinCompletion.Rejected(
                                                operationId, rejected.reply()),
                                        barrierTurn);
                            })
                    .thenCompose(stage -> stage);
        }
    }

    private CompletionStage<Void> awaitMoveCompletionInBarrier() {
        CompletionStage<Void> moving = context.moveCompletion();
        if (moving.toCompletableFuture().isDone()) {
            return CompletableFuture.completedFuture(null);
        }
        return ZLinkSerialExecutionQueue.yieldCurrent(moving).handle((ignored, failure) -> null);
    }

    CompletionStage<Void> finishRelayedCompletion(
            ZLinkActorJoinOperationId operationId,
            ZLinkActorJoinOutcome.Relayed relayed,
            ZLinkActorCallbackTurn barrierTurn) {
        return ZLinkSerialExecutionQueue.yieldCurrent(relayed.sourceCleanup())
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrap(failure);
                            if (cause instanceof ZLinkSourcePreservedException) {
                                return notifyCompletion(
                                        new ZLinkActorJoinCompletion.Failed(
                                                operationId,
                                                ((ZLinkFrameworkException) cause).kind()),
                                        barrierTurn);
                            }
                            return CompletableFuture.failedFuture(failure);
                        });
    }

    static Duration remainingTimeout(long deadlineNanos) {
        return remainingTimeout(deadlineNanos, System.nanoTime());
    }

    private static Duration remainingTimeout(long deadlineNanos, long nowNanos) {
        long remainingNanos = deadlineNanos - nowNanos;
        return remainingNanos <= 0 ? null : Duration.ofNanos(remainingNanos);
    }

    static long saturatedDeadline(long now, long timeoutNanos) {
        return timeoutNanos > 0 && now > Long.MAX_VALUE - timeoutNanos
                ? Long.MAX_VALUE
                : now + timeoutNanos;
    }

    private CompletionStage<Void> notifyCompletion(
            ZLinkActorJoinCompletion completion, ZLinkActorCallbackTurn barrierTurn) {
        return barrierTurn.run(
                () -> services.actors().deliverActorJoinCompletion(context, completion));
    }

    static ZLinkActorJoinOperationId newOperationId() {
        UUID id;
        do {
            id = UUID.randomUUID();
        } while (id.getMostSignificantBits() == 0L && id.getLeastSignificantBits() == 0L);
        return new ZLinkActorJoinOperationId(
                id.getMostSignificantBits(), id.getLeastSignificantBits());
    }

    static void validateTimeout(Duration timeout) {
        long millis;
        try {
            millis = timeout.toMillis();
            Duration remainder = timeout.minusMillis(millis);
            if (!remainder.isZero() && !remainder.isNegative()) {
                millis = Math.addExact(millis, 1L);
            }
        } catch (ArithmeticException error) {
            throw new ZLinkConfigurationException(
                    "timeout must fit the finite 1..2147483647 ms range");
        }
        if (millis < 1L || millis > Integer.MAX_VALUE) {
            throw new ZLinkConfigurationException(
                    "timeout must fit the finite 1..2147483647 ms range");
        }
    }

    private static Throwable unwrap(Throwable error) {
        return error instanceof CompletionException && error.getCause() != null
                ? error.getCause()
                : error;
    }

    static ZLinkFrameworkErrorKind completionFailureKind(Throwable error) {
        Throwable current = error;
        while (current != null) {
            if (current instanceof ZLinkFrameworkException framework) {
                return framework.kind();
            }
            if (current instanceof ZlinkRequestException request
                    && request.getResult() == RequestResult.NOT_CONNECTED) {
                return ZLinkFrameworkErrorKind.UNAVAILABLE;
            }
            if (current instanceof ZlinkSubmitException submit
                    && submit.getResult() == SubmitResult.NOT_CONNECTED) {
                return ZLinkFrameworkErrorKind.UNAVAILABLE;
            }
            current = current.getCause();
        }
        return ZLinkFrameworkErrorKind.INTERNAL_FAILURE;
    }

    private static <T> CompletionStage<T> manage(CompletionStage<T> stage) {
        return ZLinkSerialExecutionQueue.manageCurrent(stage);
    }

    private void rejectSameGateWait() {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectCurrentActorJoinWait(context.actorRef().actorId());
    }

    private void traceJoinSent() {
        ZLinkMessageFlowTracer.TracePoint tracePoint =
                services.flow() == null
                        ? null
                        : services.flow().begin(ZLinkMessageFlowOutcome.SENT);
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.SENT,
                            ZLinkDispatchErrorSurface.SPOT_ACTOR,
                            ZLinkDispatchMessageKind.ACTOR_REQUEST,
                            "JoinSpot",
                            null,
                            null,
                            null,
                            null,
                            spotId.toString(),
                            context.actorRef().actorId(),
                            null));
        }
    }

    private void traceJoinFailed(ZLinkFrameworkErrorKind kind, Throwable cause) {
        if (services.flow() == null) {
            return;
        }
        ZLinkMessageFlowTracer.TracePoint tracePoint = services.flow().beginDispatchError();
        if (tracePoint != null) {
            tracePoint.trace(
                    ZLinkMessageFlowEvent.dispatchError(
                            ZLinkDispatchErrorSurface.SPOT_ACTOR,
                            ZLinkDispatchMessageKind.ACTOR_REQUEST,
                            "JoinSpot",
                            null,
                            null,
                            null,
                            null,
                            spotId == null ? null : spotId.toString(),
                            context.actorId(),
                            ZLinkDispatchErrorReason.HANDLER_EXCEPTION,
                            ZLinkDispatchErrorAction.REPLY_ERROR,
                            kind.name(),
                            cause == null ? null : cause.toString()));
        }
    }

    private void traceJoinReplyReceived(Throwable error) {
        ZLinkMessageFlowTracer.TracePoint tracePoint =
                error != null || services.flow() == null
                        ? null
                        : services.flow().begin(ZLinkMessageFlowOutcome.REPLY_RECEIVED);
        if (tracePoint != null) {
            tracePoint.trace(
                    new ZLinkMessageFlowEvent(
                            ZLinkMessageFlowOutcome.REPLY_RECEIVED,
                            ZLinkDispatchErrorSurface.SPOT_ACTOR,
                            ZLinkDispatchMessageKind.RESPONSE,
                            "JoinSpot",
                            null,
                            null,
                            null,
                            null,
                            spotId.toString(),
                            context.actorRef().actorId(),
                            null));
        }
    }

    private ZLinkActorJoinOutcome decodeJoinResult(ZLinkBackendActorJoinResult result) {
        requireJoinCompleted(result);
        ZLinkActorJoinOutcome decoded =
                ZLinkActorJoinResults.decode(
                        services.serializer(),
                        result.joinResultCode(),
                        result.actor(),
                        context.meshName(),
                        result.replyParts());
        if (!entryTarget && decoded instanceof ZLinkActorJoinOutcome.Accepted) {
            String joinedSpotId = effectiveJoinedSpotId(result);
            context.markJoined(
                    result.actor(), joinedSpotId, services.spotResolver().apply(joinedSpotId));
        }
        return decoded;
    }

    private CompletionStage<ZLinkActorJoinOutcome> decodeJoinResultAsync(
            ZLinkBackendActorJoinResult result, long deadlineNanos) {
        ZLinkActorJoinOutcome decoded = decodeJoinResult(result);
        if (decoded instanceof ZLinkActorJoinOutcome.Rejected) {
            return CompletableFuture.completedFuture(decoded);
        }
        return entryTarget
                ? CompletableFuture.completedFuture(decoded)
                : services.locationRenewal()
                        .renew(context.actor(), context.joinedSpotId(), deadlineNanos)
                        .thenApply(ignored -> decoded);
    }

    private void requireJoinCompleted(ZLinkBackendActorJoinResult result) {
        if (result.result() != ZLinkBackendRequestResult.OK) {
            //  Spec 15-spot-actor:364-375 — a Join Failed.Kind is a runtime
            //  terminal, never NotConfigured.
            throw new ZLinkFrameworkException(
                    result.result().toFrameworkErrorKind(),
                    "actor spot join failed: " + result.result());
        }
    }

    private CompletionStage<Void> applyRemoteActorMigration(ZLinkBackendActorJoinResult result) {
        if (result.result() != ZLinkBackendRequestResult.OK
                || result.joinResultCode() != 0
                || result.actor() == null
                || context.actorRef() == null
                || result.actor().equals(context.actorRef())) {
            return CompletableFuture.completedFuture(null);
        }
        return context.rebindNativeActor(result.actor(), timeout)
                .thenRun(
                        () -> {
                            String joinedSpotId = effectiveJoinedSpotId(result);
                            if (entryTarget) {
                                context.markMovedToEntrySpot(
                                        result.actor(),
                                        new ZLinkActorRuntime.EntrySpotTarget(
                                                result.actor().nodeRid(), joinedSpotId));
                            } else {
                                context.markJoined(
                                        result.actor(),
                                        joinedSpotId,
                                        services.spotResolver().apply(joinedSpotId));
                            }
                            services.actors().abandonSourceLocationOwnership(context.actor());
                            services.actors().completeRemoteMove(context.actor());
                        });
    }

    private String effectiveJoinedSpotId(ZLinkBackendActorJoinResult result) {
        String joinedSpotId = result.joinedSpotId();
        return joinedSpotId == null || joinedSpotId.toString().isBlank() ? spotId : joinedSpotId;
    }

    private CompletionStage<SpotTransportAddress> resolveJoinTarget(Duration remaining) {
        if (explicitTarget != null) return explicitTarget.apply(remaining);
        return resolveRemoteAddress(spotId)
                .thenApply(
                        address -> {
                            if (internalRouteChannel != null) {
                                if (!internalTargetNode.equals(address.targetNodeRid())) {
                                    throw new ZLinkConfigurationException(
                                            "resolved drain target does not match selected node: "
                                                    + internalTargetNode);
                                }
                                return new SpotTransportAddress(
                                        internalRouteChannel,
                                        address.targetNodeRid(),
                                        address.spotId(),
                                        address.spotGeneration(),
                                        address.targetNodeGeneration(),
                                        address.authorityOwnerGeneration(),
                                        address.ownerLeaseGeneration(),
                                        address.spotKind(),
                                        address.stableType(),
                                        address.ownerId(),
                                        address.storeVersion(),
                                        address.authorityState());
                            }
                            return address;
                        });
    }

    private CompletionStage<ZLinkActorJoinOutcome> joinRemoteSpot(
            SpotTransportAddress target,
            Message requestPart,
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos,
            Duration remaining) {
        if ((services.canonicalMeshNode() != null
                        || services.routedTransport() != null
                        || services.transferTransport() != null)
                && (explicitTarget != null
                        || internalRouteChannel != null
                        || services.remoteAddressResolver() != null)) {
            return joinRemoteRoutedSpot(target, requestPart, operationId, deadlineNanos);
        }
        return services.spotNode()
                .joinActor(
                        context.actorRef(),
                        target.targetNodeRid(),
                        spotId,
                        target.spotGeneration(),
                        List.of(requestPart),
                        remaining)
                .thenCompose(
                        result ->
                                applyRemoteActorMigration(result)
                                        .thenCompose(
                                                ignored ->
                                                        decodeJoinResultAsync(
                                                                result, deadlineNanos)));
    }

    private CompletionStage<ZLinkActorJoinOutcome> joinRemoteRoutedSpot(
            SpotTransportAddress target,
            Message requestPart,
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos) {
        rememberResolvedSpotAuthority(target);
        ZLinkBackendActorRef currentActorRef = context.actorRef();
        return services.actors()
                .readActorJoinAuthority(currentActorRef.actorId())
                .thenCompose(
                        authority -> {
                            if (authority.objectGeneration() != currentActorRef.generation()
                                    || !authority
                                            .ownerNodeRid()
                                            .equals(currentActorRef.nodeRid())) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                                                "Actor Join Authority row does not"
                                                        + " match the source Actor fence"));
                            }
                            String actorType = authority.stableType();
                            String transferId = newRelocationId(operationId).toString();
                            ZLinkInternalMeshNode meshNode = services.canonicalMeshNode();
                            if (meshNode == null) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "canonical actor Join mesh transport is"
                                                        + " unavailable"));
                            }
                            return requestCanonicalActorJoin(
                                    meshNode,
                                    target,
                                    currentActorRef,
                                    authority,
                                    requestPart,
                                    transferId,
                                    actorType,
                                    operationId,
                                    deadlineNanos);
                        });
    }

    private CompletionStage<ZLinkActorJoinOutcome> requestCanonicalActorJoin(
            ZLinkInternalMeshNode meshNode,
            SpotTransportAddress target,
            ZLinkBackendActorRef sourceActor,
            ZLinkActorRuntime.ActorJoinAuthority authority,
            Message requestPart,
            String transferId,
            String actorType,
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos) {
        Duration remaining = remainingTimeout(deadlineNanos, services.nanoTime().getAsLong());
        if (remaining == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Actor join deadline elapsed before canonical admission"));
        }
        byte[] payload = requestPart.toByteArray();
        ZLinkInternalMeshNode.CanonicalActorJoinRequest canonical =
                canonicalActorJoinRequest(
                        sourceActor,
                        authority,
                        target,
                        entryTarget,
                        request.contentType(),
                        payload);
        return meshNode.requestCanonicalActorJoin(canonical, remaining)
                .thenCompose(
                        reply -> {
                            if (!reply.accepted()) {
                                return decodeCanonicalJoinResult(
                                        rejectedRemoteJoin(sourceActor, reply.applicationReply()));
                            }
                            Message applicationReply =
                                    reply.applicationReply().isEmpty()
                                            ? Message.from(new byte[0])
                                            : Message.from(reply.applicationReply().getFirst());
                            reply.applicationReply().forEach(Message::close);
                            return submitCanonicalRelocation(
                                    target,
                                    reply.handoffId() == null
                                            ? transferId
                                            : reply.handoffId().toString(),
                                    actorType,
                                    sourceActor,
                                    applicationReply,
                                    reply.receiveChunkLimitBytes(),
                                    reply.replyContentType(),
                                    operationId,
                                    deadlineNanos);
                        });
    }

    private static ZLinkInternalMeshNode.CanonicalActorJoinRequest canonicalActorJoinRequest(
            ZLinkBackendActorRef actor,
            ZLinkActorRuntime.ActorJoinAuthority authority,
            SpotTransportAddress target,
            boolean entry,
            String contentType,
            byte[] payload) {
        return new ZLinkInternalMeshNode.CanonicalActorJoinRequest(
                actor,
                authority.ownerNodeGeneration(),
                authority.authorityOwnerGeneration(),
                authority.ownerLeaseGeneration(),
                target.targetNodeRid(),
                target.targetNodeGeneration(),
                target.spotId(),
                target.spotGeneration(),
                target.authorityOwnerGeneration(),
                target.ownerLeaseGeneration(),
                entry,
                CANONICAL_ACTOR_JOIN_PACKET_NAME,
                contentType,
                payload);
    }

    private CompletionStage<ZLinkActorJoinOutcome> submitCanonicalRelocation(
            SpotTransportAddress address,
            String transferId,
            String actorType,
            ZLinkBackendActorRef sourceActor,
            Message admissionReply,
            long advertisedReceiveChunkLimitBytes,
            String replyContentType,
            ZLinkActorJoinOperationId operationId,
            long deadlineNanos) {
        Duration remaining = remainingTimeout(deadlineNanos, services.nanoTime().getAsLong());
        byte[] rawReply;
        try {
            rawReply = admissionReply.toByteArray();
        } finally {
            admissionReply.close();
        }
        if (remaining == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.DEADLINE_EXCEEDED,
                            "Actor join deadline elapsed after admission"));
        }
        ZLinkActorJoinRelocationPort.Goal goal =
                new ZLinkActorJoinRelocationPort.Goal(
                        UUID.fromString(transferId),
                        operationId,
                        sourceActor,
                        context.meshName(),
                        actorType,
                        address.spotId(),
                        address.spotGeneration(),
                        address.targetNodeRid(),
                        address.targetNodeGeneration(),
                        address.authorityOwnerGeneration(),
                        address.ownerLeaseGeneration(),
                        rawReply,
                        deferredActiveTurnSeal,
                        Math.max(0L, advertisedReceiveChunkLimitBytes),
                        request.contentType(),
                        request.body().toByteArray(),
                        replyContentType,
                        deferred.get());
        return services.actors()
                .relocateActorJoin(goal, remaining)
                .thenApply(
                        submission ->
                                new ZLinkActorJoinOutcome.Relayed(submission.sourceCleanup()));
    }

    private CompletionStage<ZLinkActorJoinOutcome> decodeCanonicalJoinResult(
            ZLinkBackendActorJoinResult result) {
        requireJoinCompleted(result);
        return CompletableFuture.completedFuture(
                ZLinkActorJoinResults.decode(
                        services.serializer(),
                        result.joinResultCode(),
                        result.actor(),
                        context.meshName(),
                        result.replyParts()));
    }

    private static UUID newRelocationId(ZLinkActorJoinOperationId operationId) {
        UUID id;
        do {
            id = UUID.randomUUID();
        } while (operationId != null
                && id.getMostSignificantBits() == operationId.high()
                && id.getLeastSignificantBits() == operationId.low());
        return id;
    }

    private void rememberResolvedSpotAuthority(SpotTransportAddress target) {
        if (target.spotGeneration() <= 0
                || target.authorityOwnerGeneration() <= 0
                || target.ownerLeaseGeneration() <= 0) {
            return;
        }
        services.spotNode()
                .entrySpot()
                .rememberSpotAuthority(
                        target.targetNodeRid(),
                        target.spotId(),
                        target.spotGeneration(),
                        target.authorityOwnerGeneration(),
                        target.ownerLeaseGeneration());
    }

    private ZLinkBackendActorJoinResult rejectedRemoteJoin(
            ZLinkBackendActorRef currentActorRef, List<Message> replyParts) {
        return new ZLinkBackendActorJoinResult(
                ZLinkBackendRequestResult.OK,
                1,
                currentActorRef,
                spotId,
                currentActorRef.generation(),
                0,
                replyParts);
    }

    private CompletionStage<SpotTransportAddress> resolveRemoteAddress(String spotId) {
        if (services.remoteAddressResolver() == null) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_FOUND,
                            "local Join target is unavailable: " + spotId));
        }
        return resolveHandle(services.remoteAddressResolver(), spotId)
                .thenCompose(services.remoteAddressResolver()::resolve)
                .thenApply(
                        address -> {
                            if (address.isEmpty()) {
                                throw new ZLinkFrameworkException(
                                        ZLinkFrameworkErrorKind.NOT_FOUND,
                                        "SPOT owner was not found: " + spotId);
                            }
                            if (address.get().targetNodeRid() == null
                                    || address.get().spotGeneration() <= 0) {
                                throw new ZLinkConfigurationException(
                                        "SPOT remote address resolver returned an incomplete owner"
                                                + " snapshot: "
                                                + spotId);
                            }
                            return address.get();
                        });
    }

    private static CompletionStage<SpotHandle> resolveHandle(
            SpotTransportAddressResolver resolver, String spotId) {
        if (!(resolver instanceof SpotHandleResolver handles)) {
            return CompletableFuture.failedFuture(
                    new ZLinkConfigurationException(
                            "SPOT transport resolver does not provide opaque handles"));
        }
        return handles.resolveSpotHandle(spotId)
                .thenApply(
                        handle ->
                                handle.orElseThrow(
                                        () ->
                                                new ZLinkFrameworkException(
                                                        ZLinkFrameworkErrorKind.NOT_FOUND,
                                                        "SPOT handle was not found: " + spotId)));
    }

    /** The request bytes of a Join and the content type of the codec that wrote them. */
    record Request(Message body, String contentType) {
        /** A Join without an application request. */
        static Request empty() {
            return new Request(Message.from(new byte[0]), ZLinkFrameworkJsonProfile.CONTENT_TYPE);
        }
    }

    @FunctionalInterface
    interface ActorJoinedLocationRenewal {
        CompletionStage<Void> renew(ZLinkActor actor, String spotId, long deadlineNanos);
    }

    @FunctionalInterface
    interface TransferTransport {
        CompletionStage<List<Message>> request(
                SpotTransportAddress address,
                List<Message> parts,
                Duration timeout,
                boolean internalRoute);
    }

    record Services(
            ZLinkInternalSpotNode spotNode,
            Function<String, ZLinkSpot<?>> spotResolver,
            SpotTransportAddressResolver remoteAddressResolver,
            ZLinkChannelRuntime routedTransport,
            TransferTransport transferTransport,
            ZLinkInternalMeshNode canonicalMeshNode,
            ZLinkMessageSerializer serializer,
            ZLinkMessageFlowTracer flow,
            ZLinkActorRuntime actors,
            ActorJoinedLocationRenewal locationRenewal,
            java.util.function.LongSupplier nanoTime) {
        Services(
                ZLinkInternalSpotNode spotNode,
                Function<String, ZLinkSpot<?>> spotResolver,
                SpotTransportAddressResolver remoteAddressResolver,
                ZLinkChannelRuntime routedTransport,
                TransferTransport transferTransport,
                ZLinkInternalMeshNode canonicalMeshNode,
                ZLinkMessageSerializer serializer,
                ZLinkMessageFlowTracer flow,
                ZLinkActorRuntime actors,
                ActorJoinedLocationRenewal locationRenewal) {
            this(
                    spotNode,
                    spotResolver,
                    remoteAddressResolver,
                    routedTransport,
                    transferTransport,
                    canonicalMeshNode,
                    serializer,
                    flow,
                    actors,
                    locationRenewal,
                    System::nanoTime);
        }

        Services {
            Objects.requireNonNull(nanoTime, "nanoTime");
        }
    }
}
