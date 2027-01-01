package systems.zlink.framework.runtime.spots;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.locations.ZLinkPlacementObjectKind;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkUserSpotOperationException;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableSpotFactory;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace.UncertainClosingOutcome;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;

import java.nio.ByteBuffer;
import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class ZLinkUserSpotOperationHandler
        implements ZLinkInternalMeshNode.UserSpotOperationHandler {
    private volatile Runnable afterCloseAuthorityDeletedForTest = () -> {};
    // Schema terminal-failure-integrity pairs moving/stale failures with conflict (107).
    // Generic activation InvalidOperation uses invalidState (111) in the failure mapper.
    private static final int TERMINAL_CONFLICT = RequestResult.CONFLICT.value();
    private static final ZLinkStoreCancellation OPEN = () -> false;
    private final String meshName;
    private final ZLinkInternalMeshNode node;
    final ZLinkLocationRepository authorityStore;
    private final ZLinkSpotRuntime runtime;
    private final ZLinkSpotLifecycle lifecycle;
    private final ZLinkActivationAdmission activationAdmission;
    private final ZLinkMessageSerializer serializer;
    private final Map<String, RelocatableSpotFactory<?>> factories;
    private final ZLinkServiceAuthorityPayloadCodec authorities =
            new ZLinkServiceAuthorityPayloadCodec();
    private final ZLinkServiceM6AWireCodec payloads = new ZLinkServiceM6AWireCodec();
    private final ZLinkServiceM6BWireCodec wire = new ZLinkServiceM6BWireCodec();

    void setAfterCloseAuthorityDeletedForTest(Runnable callback) {
        afterCloseAuthorityDeletedForTest = callback;
    }

    ZLinkUserSpotOperationHandler(
            String meshName,
            ZLinkInternalMeshNode node,
            ZLinkLocationRepository authorityStore,
            ZLinkSpotRuntime runtime,
            ZLinkSpotLifecycle lifecycle,
            ZLinkMessageSerializer serializer,
            Map<String, RelocatableSpotFactory<?>> factories,
            ZLinkActivationAdmission activationAdmission) {
        this.meshName = meshName;
        this.node = node;
        this.authorityStore = authorityStore;
        this.runtime = runtime;
        this.lifecycle = lifecycle;
        this.activationAdmission = activationAdmission;
        this.serializer = serializer;
        this.factories = Map.copyOf(factories);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request) {
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        Creation creation;
        try {
            creation = lifecycle.startCreation();
        } catch (ZLinkFrameworkException closed) {
            return create(request, operation, null, closed, () -> false);
        }
        // The operation can end before the factory does.
        var created = create(request, operation, creation, null, () -> false);
        return creation == null ? created : creation.untilLost(created);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request, Creation acceptedCreation) {
        return create(
                request,
                acceptedCreation,
                () -> acceptedCreation != null && acceptedCreation.isEnded());
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            Creation acceptedCreation,
            java.util.function.BooleanSupplier stopRetry) {
        if (acceptedCreation == null) return create(request);
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        var created = create(request, operation, acceptedCreation, null, stopRetry);
        return acceptedCreation.untilLost(created);
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkFrameworkException closed,
            java.util.function.BooleanSupplier stopRetry) {
        return authorityStore
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        terminal ->
                                terminal instanceof ZLinkCreationTerminalFound found
                                        ? replayTerminal(request, found.terminalEnvelope())
                                        : createWithoutTerminal(
                                                request, operation, creation, closed, stopRetry));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> createWithoutTerminal(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkFrameworkException closed,
            java.util.function.BooleanSupplier stopRetry) {
        var intent = request.intent();
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }
        if (closed != null || activationAdmission.isShuttingDown()) {
            return CompletableFuture.failedFuture(
                    routeNotConnected("User Spot host is not accepting new creations"));
        }
        if (!intent.targetNodeRid().equals(node.status().routingId())
                || intent.targetNodeGeneration() != node.status().lifecycleGeneration()
                || !node.isServing()) {
            return CompletableFuture.failedFuture(
                    routeNotConnected("User Spot target lifecycle or state mismatch"));
        }
        var factory = factories.get(intent.stableType());
        if (factory == null) {
            return CompletableFuture.failedFuture(
                    routeNotConnected("User Spot factory is not configured"));
        }
        ZLinkLocationOwnerToken owner = runtime.currentLocationOwnerToken();
        if (owner == null) {
            return CompletableFuture.failedFuture(
                    routeNotConnected("User Spot owner lease is not active"));
        }
        return activationAdmission.admit(
                "User Spot '" + intent.spotId() + "'",
                () -> reserveAndCreate(request, operation, creation, owner, factory, stopRetry),
                full ->
                        CompletableFuture.failedFuture(
                                routeNotConnected("User Spot creation admission is closed")));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> reserveAndCreate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkLocationOwnerToken owner,
            RelocatableSpotFactory<?> factory,
            java.util.function.BooleanSupplier stopRetry) {
        var intent = request.intent();
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return CompletableFuture.failedFuture(ZLinkObjectCreationDeadline.exceeded(null));
        }
        if (!node.isServing()) {
            return CompletableFuture.failedFuture(
                    routeNotConnected("User Spot target is not serving"));
        }
        long nodeGeneration = node.status().lifecycleGeneration();
        String key = ZLinkAuthorityKeyCodec.spot(intent.spotId());
        byte[] creating =
                authorities.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.CREATING,
                        intent.stableType(),
                        intent.spotId(),
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        nodeGeneration);
        var reserveRequest =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.USER_SPOT,
                        key,
                        intent.stableType(),
                        operation,
                        new ZLinkMeshNodeDescriptorKey(meshName, node.status().routingId()),
                        nodeGeneration,
                        owner,
                        creating,
                        ZLinkPlacementCapacityBundle.spot(
                                ZLinkPlacementObjectKind.USER_SPOT, intent.stableType(), 1));
        return ZLinkTargetReservation.reserve(
                        authorityStore,
                        runtime.unconfirmedReservationTracker(),
                        reserveRequest,
                        () -> System.currentTimeMillis() >= intent.deadlineUnixMs(),
                        () ->
                                node.status().lifecycleGeneration() == nodeGeneration
                                        && (creation == null
                                                ? runtime.holdsLocationOwnerLease(owner)
                                                : creation.isHeld(owner)),
                        stopRetry)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkObjectOperationCompleted completed) {
                                return replayTerminal(request, completed.terminalEnvelope());
                            }
                            if (result instanceof ZLinkPlacementCapacityExhausted) {
                                return CompletableFuture.failedFuture(
                                        routeNotConnected("User Spot placement capacity full"));
                            }
                            if (result instanceof ZLinkObjectConflict conflict
                                    && conflict.current() instanceof ZLinkAuthorityMissing) {
                                return CompletableFuture.failedFuture(
                                        routeNotConnected("User Spot reservation unavailable"));
                            }
                            if (result instanceof ZLinkObjectAlreadyExists
                                    || result instanceof ZLinkObjectConflict) {
                                return CompletableFuture.failedFuture(
                                        createMoving("User Spot authority already exists"));
                            }
                            if (result instanceof ZLinkObjectTypeMismatch) {
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                                                "User Spot type does not match"));
                            }
                            if (!(result instanceof ZLinkObjectReserved reserved)) {
                                return CompletableFuture.failedFuture(
                                        createMoving(
                                                "User Spot reservation failed: "
                                                        + result.getClass().getSimpleName()));
                            }
                            ZLinkObjectReservation reservation = reserved.reservation();
                            var admission = new Admission(reservation, factory);
                            if (creation != null) {
                                creation.reservedAs(reservation);
                                try {
                                    creation.requireHeld(reservation.targetOwner());
                                } catch (ZLinkFrameworkException lost) {
                                    return abortCreation(
                                            reservation,
                                            creation,
                                            createMoving(
                                                    "User Spot owner lease ended after reserve"));
                                }
                                var previous =
                                        creation.precedingLocalGeneration(
                                                admission.reservation(), intent.deadlineUnixMs());
                                if (previous != null)
                                    return previous.exceptionallyCompose(
                                                    failure ->
                                                            abortCreation(
                                                                            admission.reservation(),
                                                                            creation,
                                                                            unwrap(failure))
                                                                    .thenApply(
                                                                            ignored -> (Void) null))
                                            .thenCompose(
                                                    ignored ->
                                                            createFromPayload(
                                                                    request, operation, creation,
                                                                    admission));
                            }
                            return createFromPayload(request, operation, creation, admission);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> createFromPayload(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            Admission admission) {
        var expired = abortIfExpired(request, creation, admission);
        if (expired != null) {
            return expired;
        }
        return awaitOwnerAdmission(creation, request.intent().deadlineUnixMs())
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure -> {
                            if (failure != null)
                                return abortCreation(
                                        admission.reservation(), creation, unwrap(failure));
                            ZLinkMessage createRequest;
                            try {
                                var application = request.intent().payload();
                                createRequest =
                                        ZLinkReceivedPayload.fromEncoded(
                                                ZLinkEncodedPayload.from(application.payload()),
                                                ZLinkCodecRegistration
                                                        .serializerForReceivedContentType(
                                                                serializer,
                                                                application.contentType()),
                                                application.contentType());
                            } catch (RuntimeException invalid) {
                                return abortCreation(admission.reservation(), creation, invalid);
                            }
                            return prepare(request, operation, creation, admission, createRequest);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> abortIfExpired(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            Creation creation,
            Admission admission) {
        return System.currentTimeMillis() >= request.intent().deadlineUnixMs()
                ? abortCreation(
                        admission.reservation(),
                        creation,
                        ZLinkObjectCreationDeadline.exceeded(null))
                : null;
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> abortCreation(
            ZLinkObjectReservation reservation, Creation creation, Throwable failure) {
        return abort(reservation, creation)
                .thenCompose(ignored -> CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> prepare(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            Admission admission,
            ZLinkMessage createRequest) {
        @SuppressWarnings("unchecked")
        Class<? extends ZLinkSpot<?>> spotType =
                (Class<? extends ZLinkSpot<?>>) admission.factory().spotType();
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                lifecycle.prepareReserved(
                                        meshName,
                                        spotType,
                                        request.intent().spotId(),
                                        admission.reservation().objectGeneration(),
                                        createRequest,
                                        request.intent().deadlineUnixMs()))
                .thenCompose(prepared -> finish(request, operation, creation, admission, prepared))
                .exceptionallyCompose(
                        failure -> {
                            var cause = unwrap(failure);
                            if (cause
                                    instanceof ZLinkTargetReservation.OutcomeUnconfirmedException) {
                                return CompletableFuture.failedFuture(cause);
                            }
                            if (cause
                                    instanceof ZLinkObjectCreationDeadline.ApplicationFailure app) {
                                return failCreate(
                                        request,
                                        operation,
                                        creation,
                                        admission.reservation(),
                                        app.getCause());
                            }
                            if (cause instanceof CancellationException) {
                                cause =
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                "User Spot creation was cancelled",
                                                cause);
                            }
                            return abortCreation(admission.reservation(), creation, cause);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> failCreate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            Throwable cause) {
        if (creation != null && !creation.enterFinalWrite()) {
            return abortCreation(
                    reservation,
                    creation,
                    createMoving("User Spot owner lease ended before failure write"));
        }
        var failure =
                ZLinkRequestFailureMapping.receivedFailure(
                        ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                        "User Spot creation failed",
                        FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE,
                        Map.of(),
                        cause);
        int[] pair = ZLinkRequestFailureMapping.outgoing(failure);
        byte[] envelope =
                wire.encodeCreationOperationTerminal(
                        new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                pair[0], pair[1], null, null));
        var terminal =
                new ZLinkCreationOperationTerminal(
                        operation,
                        reservation,
                        ZLinkCreationTerminalState.FAILED,
                        envelope,
                        Instant.ofEpochMilli(request.intent().deadlineUnixMs())
                                .plus(ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION));
        return ZLinkTargetReservation.settle(
                        authorityStore,
                        reservation,
                        operation,
                        () -> ownsLive(reservation, creation),
                        creation == null ? null : creation.lostSignal(),
                        current ->
                                authorityStore.abort(
                                        current,
                                        terminalFor(terminal, current),
                                        () -> !ownsLive(current, creation)),
                        result ->
                                result == ZLinkObjectAbortResult.ABORTED
                                        || result == ZLinkObjectAbortResult.ALREADY_ABORTED)
                .thenCompose(
                        settled ->
                                switch (settled.outcome()) {
                                    case APPLIED -> {
                                        finishReservation(reservation);
                                        yield CompletableFuture.failedFuture(failure);
                                    }
                                    case TERMINAL_FOUND -> {
                                        finishReservation(reservation);
                                        yield replayTerminal(request, settled.terminalEnvelope());
                                    }
                                    case RESERVATION_ENDED ->
                                            CompletableFuture.failedFuture(
                                                    createMoving("User Spot reservation changed"));
                                    case LEASE_ENDED -> outcomeUnconfirmed(creation);
                                });
    }

    /** The target answers nothing, and a renewal removes what the Store may hold (§7). */
    private static <T> CompletionStage<T> outcomeUnconfirmed(Creation creation) {
        if (creation != null) creation.abandonUnconfirmedReady();
        return CompletableFuture.failedFuture(
                new ZLinkTargetReservation.OutcomeUnconfirmedException());
    }

    private void finishReservation(ZLinkObjectReservation reservation) {
        runtime.unconfirmedReservationTracker().finishReservation(reservation.reservationVersion());
    }

    private boolean ownsLive(ZLinkObjectReservation reservation, Creation creation) {
        if (node.status().lifecycleGeneration()
                != reservation.targetDescriptorLifecycleGeneration()) {
            return false;
        }
        return creation == null
                ? runtime.holdsLocationOwnerLease(reservation.targetOwner())
                : creation.isHeld(reservation.targetOwner());
    }

    private static ZLinkCreationOperationTerminal terminalFor(
            ZLinkCreationOperationTerminal template, ZLinkObjectReservation reservation) {
        return template.reservation().equals(reservation)
                ? template
                : new ZLinkCreationOperationTerminal(
                        template.operation(),
                        reservation,
                        template.state(),
                        template.terminalEnvelope(),
                        template.expiresAt());
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> replayTerminal(
            ZLinkInternalMeshNode.UserSpotCreateRequest request, byte[] envelope) {
        try {
            var decoded =
                    wire.decodeCreationOperationTerminal(
                            envelope, meshName, node.status().routingId());
            if (decoded.terminalResult() != RequestResult.OK.value()) {
                return failed(
                        decoded.terminalResult(),
                        decoded.failureCode(),
                        "User Spot creation failed");
            }
            if (decoded.creation() == null) {
                return failed(
                        RequestResult.PROTOCOL_ERROR.value(),
                        FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                        "Unexpected retained User Spot creation result");
            }
            var frame = decoded.applicationPayload();
            ZLinkMessage reply =
                    frame == null
                            ? null
                            : ZLinkReceivedPayload.fromEncoded(
                                    ZLinkEncodedPayload.from(frame.payload()),
                                    ZLinkCodecRegistration.serializerForReceivedContentType(
                                            serializer, frame.contentType()),
                                    frame.contentType());
            long generation = decoded.creation().actor().objectGeneration();
            return switch (decoded.creation().result()) {
                case CREATED ->
                        CompletableFuture.completedFuture(
                                response(
                                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.CREATED,
                                        request,
                                        generation,
                                        reply));
                case EXISTING ->
                        CompletableFuture.completedFuture(
                                response(
                                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.EXISTING,
                                        request,
                                        generation,
                                        null));
                case REJECTED ->
                        CompletableFuture.completedFuture(
                                response(
                                        ZLinkServiceM6BWireCodec.UserSpotCreateResult.REJECTED,
                                        request,
                                        generation,
                                        reply));
            };
        } catch (IllegalArgumentException | ZLinkFrameworkException undecodable) {
            return failed(
                    RequestResult.PROTOCOL_ERROR.value(),
                    FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                    "Invalid retained User Spot creation terminal");
        }
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCloseResponse> close(
            ZLinkInternalMeshNode.UserSpotCloseRequest request) {
        var fence = request.intent().target();
        Instant deadline = Instant.ofEpochMilli(request.intent().deadlineUnixMs());
        SpotActivation activation = lifecycle.spotActivationFor(fence.spotId());
        CompletionStage<Boolean> close =
                activation == null
                                || activation.context.objectGeneration() != fence.objectGeneration()
                        ? closeOnLifecycle(null, fence, deadline)
                        : activation
                                .context
                                .enqueueClose(() -> closeOnLifecycle(activation, fence, deadline))
                                .exceptionallyCompose(
                                        failure -> {
                                            Throwable cause = unwrap(failure);
                                            if (cause instanceof ZLinkFrameworkException typed
                                                    && typed.kind()
                                                            == ZLinkFrameworkErrorKind
                                                                    .UNAVAILABLE) {
                                                return CompletableFuture.failedFuture(
                                                        closeConflict(
                                                                FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                                                typed.getMessage()));
                                            }
                                            return CompletableFuture.failedFuture(failure);
                                        });
        return close.thenApply(ZLinkInternalMeshNode.UserSpotCloseResponse::new);
    }

    /**
     * Runs the target owner's Close for {@code fence}. The caller runs this on the User Spot
     * lifecycle lane when the activation exists, so a Join or leave accepted earlier on that lane
     * has decided its membership before the membership check here.
     */
    CompletionStage<Boolean> closeOnLifecycle(
            SpotActivation closeOwner,
            ZLinkServiceM6BWireCodec.UserSpotCloseFence fence,
            Instant deadline) {
        var retained = retainedClose(fence);
        if (retained != null) {
            var registration = retained.registration();
            if (closeOwner == null && registration != null && !registration.isDone()) {
                return registration.copy();
            }
            return runClose(closeOwner, retained);
        }
        String key = ZLinkAuthorityKeyCodec.spot(fence.spotId());
        // Store completion resumes the Close turn before membership and callback execution.
        return ZLinkSerialExecutionQueue.yieldCurrent(authorityStore.read(key, OPEN))
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return CompletableFuture.completedFuture(false);
                            }
                            var authority =
                                    authorities
                                            .decode(snapshot.payload())
                                            .orElseThrow(
                                                    () ->
                                                            closeConflict(
                                                                    FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                                                    "invalid User Spot authority"));
                            if (snapshot.objectGeneration() != fence.objectGeneration()) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                                        "User Spot generation is stale");
                            }
                            if (authority.user().isEmpty()
                                    || !authority.spotId().equals(fence.spotId())
                                    || snapshot.allocation().objectKind()
                                            != ZLinkPlacementObjectKind.USER_SPOT
                                    || !authority.meshName().equals(meshName)
                                    || !authority.nodeRid().equals(node.status().routingId())
                                    || authority.nodeGeneration()
                                            != node.status().lifecycleGeneration()
                                    || snapshot.allocation().state()
                                            != ZLinkPlacementAllocationState.ACTIVE
                                    || snapshot.authorityOwnerGeneration()
                                            != fence.authorityOwnerGeneration()
                                    || !snapshot.storeVersion().equals(fence.storeVersion())) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                        "User Spot owner fence has changed");
                            }
                            if (authority.state()
                                    == ZLinkServiceAuthorityPayloadCodec.State.CLOSING) {
                                var closing =
                                        runtime.retainedClose(
                                                fence.spotId(),
                                                fence.objectGeneration(),
                                                fence.authorityOwnerGeneration());
                                if (closing == null || closing.commandFence() == null) {
                                    throw closeConflict(
                                            FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                            "Closing User Spot is missing its owner coordinator");
                                }
                                return runClose(closeOwner, closing);
                            }
                            if (authority.state()
                                    != ZLinkServiceAuthorityPayloadCodec.State.READY) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                        "User Spot is moving");
                            }
                            ZLinkSpotLifecycle.CloseReadiness readiness =
                                    lifecycle.closeReadiness(
                                            fence.spotId(), fence.objectGeneration());
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.HAS_ACTORS) {
                                return CompletableFuture.completedFuture(false);
                            }
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.LOCAL_MISSING) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                        "Ready User Spot is missing local admission");
                            }
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.GENERATION_STALE) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                                        "User Spot local generation is stale");
                            }
                            byte[] closing =
                                    authorities.encodeUser(
                                            ZLinkServiceAuthorityPayloadCodec.State.CLOSING,
                                            authority.stableType(),
                                            fence.spotId(),
                                            snapshot.ownerId(),
                                            snapshot.ownerLeaseGeneration(),
                                            meshName,
                                            node.status().routingId(),
                                            node.status().lifecycleGeneration());
                            SpotActivation activation = lifecycle.spotActivationFor(fence.spotId());
                            if (activation == null) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                        "Ready User Spot is missing local activation");
                            }
                            AtomicReference<String> closingVersion = new AtomicReference<>();
                            AtomicReference<ZLinkSpotCloseCoordinator> coordinatorOwner =
                                    new AtomicReference<>();
                            ZLinkSpotCloseCoordinator coordinator =
                                    activation.closeCoordinator(
                                            () ->
                                                    new ZLinkSpotCloseCoordinator(
                                                            () ->
                                                                    authorityStore
                                                                            .read(key, OPEN)
                                                                            .handle(
                                                                                    (current,
                                                                                            readFailure) -> {
                                                                                        if (readFailure
                                                                                                != null) {
                                                                                            throw new ZLinkSpotCloseCoordinator
                                                                                                    .UncertainCommitFailure(
                                                                                                    readFailure,
                                                                                                    readFailure);
                                                                                        }
                                                                                        return current;
                                                                                    })
                                                                            .thenCompose(
                                                                                    current -> {
                                                                                        if (current
                                                                                                        instanceof
                                                                                                        ZLinkAuthoritySnapshot
                                                                                                                committed
                                                                                                && committed
                                                                                                                .objectGeneration()
                                                                                                        == fence
                                                                                                                .objectGeneration()
                                                                                                && committed
                                                                                                                .authorityOwnerGeneration()
                                                                                                        == fence
                                                                                                                .authorityOwnerGeneration()
                                                                                                && java
                                                                                                        .util
                                                                                                        .Arrays
                                                                                                        .equals(
                                                                                                                committed
                                                                                                                        .payload(),
                                                                                                                closing)) {
                                                                                            return recordClosing(
                                                                                                            key,
                                                                                                            committed,
                                                                                                            closingVersion)
                                                                                                    .thenApply(
                                                                                                            ignored ->
                                                                                                                    true);
                                                                                        }
                                                                                        if (!(current
                                                                                                        instanceof
                                                                                                        ZLinkAuthoritySnapshot
                                                                                                                ready)
                                                                                                || !ready.storeVersion()
                                                                                                        .equals(
                                                                                                                snapshot
                                                                                                                        .storeVersion())) {
                                                                                            return CompletableFuture
                                                                                                    .failedFuture(
                                                                                                            closeConflict(
                                                                                                                    FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                                                                                                    "User Spot"
                                                                                                                            + " authority"
                                                                                                                            + " changed"
                                                                                                                            + " before"
                                                                                                                            + " Closing"));
                                                                                        }
                                                                                        return authorityStore
                                                                                                .compareExchange(
                                                                                                        key,
                                                                                                        new ZLinkAuthorityExpectFound(
                                                                                                                snapshot
                                                                                                                        .storeVersion()),
                                                                                                        new ZLinkAuthorityPut(
                                                                                                                closing),
                                                                                                        OPEN)
                                                                                                .thenCompose(
                                                                                                        write -> {
                                                                                                            if (!(write
                                                                                                                    instanceof
                                                                                                                    ZLinkAuthorityStored
                                                                                                                            stored)) {
                                                                                                                throw closeConflict(
                                                                                                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                                                                                                        "User Spot"
                                                                                                                                + " authority"
                                                                                                                                + " changed"
                                                                                                                                + " before"
                                                                                                                                + " Closing");
                                                                                                            }
                                                                                                            return recordClosing(
                                                                                                                            key,
                                                                                                                            stored
                                                                                                                                    .snapshot(
                                                                                                                                            key),
                                                                                                                            closingVersion)
                                                                                                                    .thenApply(
                                                                                                                            ignored ->
                                                                                                                                    true);
                                                                                                        })
                                                                                                .exceptionallyCompose(
                                                                                                        failure ->
                                                                                                                authorityStore
                                                                                                                        .read(
                                                                                                                                key,
                                                                                                                                OPEN)
                                                                                                                        .handle(
                                                                                                                                (observed,
                                                                                                                                        readFailure) -> {
                                                                                                                                    if (readFailure
                                                                                                                                            != null) {
                                                                                                                                        throw new ZLinkSpotCloseCoordinator
                                                                                                                                                .UncertainCommitFailure(
                                                                                                                                                failure,
                                                                                                                                                readFailure);
                                                                                                                                    }
                                                                                                                                    return observed;
                                                                                                                                })
                                                                                                                        .thenCompose(
                                                                                                                                observed -> {
                                                                                                                                    if (observed
                                                                                                                                                    instanceof
                                                                                                                                                    ZLinkAuthoritySnapshot
                                                                                                                                                            committed
                                                                                                                                            && committed
                                                                                                                                                            .objectGeneration()
                                                                                                                                                    == fence
                                                                                                                                                            .objectGeneration()
                                                                                                                                            && committed
                                                                                                                                                            .authorityOwnerGeneration()
                                                                                                                                                    == fence
                                                                                                                                                            .authorityOwnerGeneration()
                                                                                                                                            && java
                                                                                                                                                    .util
                                                                                                                                                    .Arrays
                                                                                                                                                    .equals(
                                                                                                                                                            committed
                                                                                                                                                                    .payload(),
                                                                                                                                                            closing)) {
                                                                                                                                        return recordClosing(
                                                                                                                                                        key,
                                                                                                                                                        committed,
                                                                                                                                                        closingVersion)
                                                                                                                                                .thenCompose(
                                                                                                                                                        ignored -> {
                                                                                                                                                            coordinatorOwner
                                                                                                                                                                    .get()
                                                                                                                                                                    .markCommitted();
                                                                                                                                                            return CompletableFuture
                                                                                                                                                                    .failedFuture(
                                                                                                                                                                            failure);
                                                                                                                                                        });
                                                                                                                                    }
                                                                                                                                    return CompletableFuture
                                                                                                                                            .failedFuture(
                                                                                                                                                    failure);
                                                                                                                                }));
                                                                                    }),
                                                            List.of(
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        runtime
                                                                                                .invalidateSpotRoute(
                                                                                                        fence
                                                                                                                .spotId());
                                                                                        return activation
                                                                                                .context
                                                                                                .commitClose();
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        activation
                                                                                                .context
                                                                                                .sealTimerAdmission();
                                                                                        return CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null);
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .onClosing(
                                                                                    () ->
                                                                                            activation
                                                                                                    .closingStage(
                                                                                                            ZLinkSpotCloseReason
                                                                                                                    .EXPLICIT_CLOSE,
                                                                                                            deadline)),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        activation
                                                                                                .closePendingActorMessage();
                                                                                        return CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null);
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        activation
                                                                                                .closeActiveRouteReceives();
                                                                                        return CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null);
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    activation
                                                                                                    .context
                                                                                            ::closeTimersAsync),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        activation
                                                                                                .context
                                                                                                .closeHandlerInstances();
                                                                                        return CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null);
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () -> {
                                                                                        activation
                                                                                                .backendSpot
                                                                                                .close();
                                                                                        lifecycle
                                                                                                .retireClosed(
                                                                                                        activation);
                                                                                        return CompletableFuture
                                                                                                .completedFuture(
                                                                                                        null);
                                                                                    }),
                                                                    ZLinkSpotCloseCoordinator.Step
                                                                            .operation(
                                                                                    () ->
                                                                                            deleteClosingAuthority(
                                                                                                            key,
                                                                                                            fence,
                                                                                                            closingVersion
                                                                                                                    .get())
                                                                                                    .whenComplete(
                                                                                                            (ignored,
                                                                                                                    failure) -> {
                                                                                                                if (activation
                                                                                                                                .context
                                                                                                                                .execution
                                                                                                                        != null) {
                                                                                                                    activation
                                                                                                                            .context
                                                                                                                            .execution
                                                                                                                            .close();
                                                                                                                }
                                                                                                            }))),
                                                            failure ->
                                                                    activation.host
                                                                            .reportSpotLifecycleFailure(
                                                                                    fence.spotId(),
                                                                                    failure),
                                                            activation::markClosingCommitted));
                            coordinatorOwner.set(coordinator);
                            coordinator.setUncertainResolver(
                                    failedDecision ->
                                            reconcileUncertainClose(
                                                    activation,
                                                    coordinator,
                                                    failedDecision,
                                                    key,
                                                    fence,
                                                    deadline,
                                                    closingVersion));
                            return runClose(
                                    activation,
                                    new ZLinkSpotRuntime.RetainedClose(
                                            coordinator, fence, closingVersion::get, null));
                        });
    }

    private CompletionStage<UncertainClosingOutcome> reconcileUncertainClose(
            SpotActivation activation,
            ZLinkSpotCloseCoordinator coordinator,
            CompletableFuture<Boolean> failedDecision,
            String key,
            ZLinkServiceM6BWireCodec.UserSpotCloseFence fence,
            Instant deadline,
            AtomicReference<String> closingVersion) {
        java.util.function.Predicate<ZLinkAuthoritySnapshot> extraMatch =
                snapshot -> {
                    var authority = authorities.decode(snapshot.payload()).orElse(null);
                    return authority != null
                            && authority.user().isPresent()
                            && authority.spotId().equals(fence.spotId())
                            && snapshot.authorityOwnerGeneration()
                                    == fence.authorityOwnerGeneration();
                };
        return ZLinkRelocationClosingRace.resolveUncertainClosing(
                        () -> authorityStore.read(key, OPEN),
                        current ->
                                ZLinkRelocationClosingRace.isClosingOrMissing(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        fence.spotId(),
                                        fence.objectGeneration(),
                                        meshName,
                                        node.status().routingId(),
                                        node.status().lifecycleGeneration(),
                                        false,
                                        extraMatch,
                                        current),
                        current ->
                                ZLinkRelocationClosingRace.isReadySameIncarnation(
                                        ZLinkPlacementObjectKind.USER_SPOT,
                                        fence.spotId(),
                                        fence.objectGeneration(),
                                        meshName,
                                        node.status().routingId(),
                                        node.status().lifecycleGeneration(),
                                        extraMatch,
                                        current))
                .thenCompose(
                        resolution -> {
                            switch (resolution.outcome()) {
                                case CLOSING -> {
                                    if (coordinator.isDiscarded()) {
                                        return CompletableFuture.completedFuture(
                                                UncertainClosingOutcome.STILL_UNCERTAIN);
                                    }
                                    return recordClosing(key, resolution.snapshot(), closingVersion)
                                            .thenApply(
                                                    ignored -> {
                                                        if (!coordinator.markCommitted()) {
                                                            return UncertainClosingOutcome
                                                                    .STILL_UNCERTAIN;
                                                        }
                                                        activation.context.enqueueClose(
                                                                () ->
                                                                        closeOnLifecycle(
                                                                                activation,
                                                                                fence,
                                                                                deadline));
                                                        return systems.zlink.framework.runtime
                                                                .internal.relocation
                                                                .ZLinkRelocationClosingRace
                                                                .UncertainClosingOutcome.CLOSING;
                                                    });
                                }
                                case READY -> {
                                    if (coordinator.clearUncertainDecision(failedDecision)
                                            && activation.clearUncommittedCloseIfIdle(
                                                    coordinator)) {
                                        var retained = retainedClose(fence);
                                        if (retained != null
                                                && retained.coordinator() == coordinator) {
                                            runtime.releaseClosingCoordinator(retained);
                                        }
                                    }
                                    return CompletableFuture.completedFuture(
                                            UncertainClosingOutcome.READY);
                                }
                                case STILL_UNCERTAIN -> {
                                    return CompletableFuture.completedFuture(
                                            UncertainClosingOutcome.STILL_UNCERTAIN);
                                }
                            }
                            throw new IllegalStateException();
                        });
    }

    private ZLinkSpotRuntime.RetainedClose retainedClose(
            ZLinkServiceM6BWireCodec.UserSpotCloseFence fence) {
        var retained =
                runtime.retainedClose(
                        fence.spotId(), fence.objectGeneration(), fence.authorityOwnerGeneration());
        return retained != null && retained.matches(fence) ? retained : null;
    }

    private CompletionStage<Boolean> runClose(
            SpotActivation closeOwner, ZLinkSpotRuntime.RetainedClose close) {
        var registration = closeOwner == null ? null : closeOwner.context.registeredClose();
        var retained = runtime.retainUserClose(close, registration);
        var coordinator = retained.coordinator();
        if (retained.registration() != registration) return retained.registration().copy();
        var execution = coordinator.close();
        if (registration == null) {
            return execution.whenComplete(
                    (closed, failure) -> releaseSettledClose(retained, failure));
        }
        // The Context owns the result. Keep the detached ingress index until it settles.
        registration.whenComplete((closed, failure) -> releaseSettledClose(retained, failure));
        return execution.whenComplete(
                (closed, failure) -> {
                    if (isDefinitelyUncommitted(coordinator, failure)) {
                        closeOwner.clearUncommittedClose(coordinator);
                    }
                });
    }

    private static boolean isDefinitelyUncommitted(
            ZLinkSpotCloseCoordinator coordinator, Throwable failure) {
        return !coordinator.committed() && !ZLinkSpotCloseCoordinator.isUncertainCommit(failure);
    }

    private void releaseSettledClose(ZLinkSpotRuntime.RetainedClose retained, Throwable failure) {
        var coordinator = retained.coordinator();
        Throwable cause = failure == null ? null : unwrap(failure);
        boolean ownerChanged =
                cause instanceof ZLinkUserSpotOperationException rejected
                        && rejected.failureCode() == FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;
        if (coordinator.isDiscarded()
                || coordinator.finished()
                || isDefinitelyUncommitted(coordinator, failure)
                || ownerChanged) {
            runtime.releaseClosingCoordinator(retained);
        }
    }

    private CompletionStage<Void> recordClosing(
            String key, ZLinkAuthoritySnapshot closing, AtomicReference<String> closingVersion) {
        closingVersion.set(closing.storeVersion());
        return runtime.recordAuthorityWrite(key, () -> closing);
    }

    private CompletionStage<Void> deleteClosingAuthority(
            String key, ZLinkServiceM6BWireCodec.UserSpotCloseFence fence, String closingVersion) {
        return authorityStore
                .read(key, OPEN)
                .thenCompose(
                        current -> {
                            if (current instanceof ZLinkAuthorityMissing) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (!(current instanceof ZLinkAuthoritySnapshot closing)
                                    || !closing.storeVersion().equals(closingVersion)
                                    || closing.objectGeneration() != fence.objectGeneration()
                                    || closing.authorityOwnerGeneration()
                                            != fence.authorityOwnerGeneration()) {
                                throw closeConflict(
                                        FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                        "User Spot authority changed while closing");
                            }
                            return authorityStore
                                    .compareExchange(
                                            key,
                                            new ZLinkAuthorityExpectFound(closingVersion),
                                            new ZLinkAuthorityDelete(),
                                            OPEN)
                                    .thenAccept(
                                            deleted -> {
                                                if (!(deleted instanceof ZLinkAuthorityDeleted)) {
                                                    throw closeConflict(
                                                            FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                                                            "User Spot authority changed while"
                                                                    + " closing");
                                                }
                                            });
                        })
                .thenRun(() -> afterCloseAuthorityDeletedForTest.run());
    }

    /** A result that cannot be stored is a failed creation, as if the callback had thrown (§7). */
    private ZLinkCreationOperationTerminal preparedTerminal(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        var response = prepared.created().response();
        try {
            ZLinkServiceM6AWireCodec.ApplicationPayload frame = null;
            if (response.reply() != null) {
                var encoded = ZLinkPayloadEncoding.encode(serializer, response.reply());
                try (var payload = encoded.payload()) {
                    ByteBuffer buffer = ZLinkFrameworkMultipartView.buffer(payload, 0);
                    byte[] bytes = new byte[buffer.remaining()];
                    buffer.get(bytes);
                    frame =
                            new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                    "zlink.spot-create-reply", encoded.contentType(), bytes);
                }
            }
            var spot =
                    new ActorRef(
                            request.intent().spotId(),
                            reservation.objectGeneration(),
                            meshName,
                            node.status().routingId());
            byte[] envelope =
                    wire.encodeCreationOperationTerminal(
                            new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                    RequestResult.OK.value(),
                                    0,
                                    new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                            response.accepted()
                                                    ? ZLinkServiceM6BWireCodec.ActorCreateResult
                                                            .CREATED
                                                    : ZLinkServiceM6BWireCodec.ActorCreateResult
                                                            .REJECTED,
                                            spot),
                                    frame));
            return new ZLinkCreationOperationTerminal(
                    operation,
                    reservation,
                    response.accepted()
                            ? ZLinkCreationTerminalState.CREATED
                            : ZLinkCreationTerminalState.REJECTED,
                    envelope,
                    Instant.ofEpochMilli(request.intent().deadlineUnixMs())
                            .plus(ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION));
        } catch (RuntimeException failure) {
            throw new ZLinkObjectCreationDeadline.ApplicationFailure(failure);
        }
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> finish(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            Admission admission,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        return awaitOwnerAdmission(creation, request.intent().deadlineUnixMs())
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure ->
                                failure == null
                                        ? finishAfterOpen(
                                                request, operation, creation, admission, prepared)
                                        : SpotActivationBase.finishCleanup(
                                                        unwrap(failure),
                                                        lifecycle.discardReserved(prepared))
                                                .thenApply(ignored -> null));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> finishAfterOpen(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            Admission admission,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        ZLinkObjectReservation reservation = admission.reservation();
        try {
            // §5.1: a result under an ended lease is neither recorded nor used.
            if (creation != null) creation.requireHeld(reservation.targetOwner());
            runtime.ensureOwnerAdmissionOpen();
        } catch (ZLinkFrameworkException failure) {
            return SpotActivationBase.finishCleanup(
                            createMoving("User Spot owner lease ended after reserve"),
                            lifecycle.discardReserved(prepared))
                    .thenApply(ignored -> null);
        }
        ZLinkMessage reply = prepared.created().response().reply();
        ZLinkCreationOperationTerminal terminal;
        try {
            terminal = preparedTerminal(request, operation, reservation, prepared);
        } catch (ZLinkObjectCreationDeadline.ApplicationFailure failure) {
            return SpotActivationBase.finishCleanup(failure, lifecycle.discardReserved(prepared))
                    .thenApply(ignored -> null);
        }
        byte[] envelope = terminal.terminalEnvelope();
        if (!prepared.created().response().accepted()) {
            if (creation != null && !creation.enterFinalWrite()) {
                return lifecycle
                        .discardReserved(prepared)
                        .thenCompose(
                                ignored ->
                                        abortCreation(
                                                reservation,
                                                creation,
                                                createMoving(
                                                        "User Spot owner lease ended before"
                                                                + " rejection")));
            }
            return lifecycle
                    .discardReserved(prepared)
                    .thenCompose(
                            ignored ->
                                    ZLinkTargetReservation.settle(
                                            authorityStore,
                                            reservation,
                                            operation,
                                            () -> ownsLive(reservation, creation),
                                            creation == null ? null : creation.lostSignal(),
                                            current ->
                                                    authorityStore.reject(
                                                            current,
                                                            terminalFor(terminal, current),
                                                            () -> !ownsLive(current, creation)),
                                            result ->
                                                    result == ZLinkObjectRejectResult.REJECTED
                                                            || result
                                                                    == ZLinkObjectRejectResult
                                                                            .ALREADY_REJECTED))
                    .thenCompose(
                            settled ->
                                    switch (settled.outcome()) {
                                        case APPLIED -> {
                                            finishReservation(reservation);
                                            yield replayTerminal(request, envelope);
                                        }
                                        case TERMINAL_FOUND -> {
                                            finishReservation(reservation);
                                            yield replayTerminal(
                                                    request, settled.terminalEnvelope());
                                        }
                                        case RESERVATION_ENDED ->
                                                CompletableFuture.failedFuture(
                                                        createMoving(
                                                                "User Spot reservation changed"));
                                        case LEASE_ENDED -> outcomeUnconfirmed(creation);
                                    });
        }
        byte[] ready =
                authorities.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        request.intent().stableType(),
                        request.intent().spotId(),
                        reservation.targetOwner().ownerId(),
                        reservation.targetOwner().leaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        node.status().lifecycleGeneration());
        if (creation != null && !creation.enterFinalWrite()) {
            return lifecycle
                    .discardReserved(prepared)
                    .thenCompose(
                            ignored ->
                                    abortCreation(
                                            reservation,
                                            creation,
                                            createMoving(
                                                    "User Spot owner lease ended before Ready"
                                                            + " commit")));
        }
        Supplier<CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>> publish =
                () ->
                        ZLinkTargetReservation.settle(
                                        authorityStore,
                                        reservation,
                                        operation,
                                        () -> ownsLive(reservation, creation),
                                        creation == null ? null : creation.lostSignal(),
                                        current ->
                                                authorityStore.commit(
                                                        current,
                                                        ready,
                                                        terminalFor(terminal, current),
                                                        () ->
                                                                !ownsLive(current, creation)
                                                                        || (creation != null
                                                                                && creation
                                                                                        .isHostShutdownStopReached())),
                                        result ->
                                                result == ZLinkObjectCommitResult.COMMITTED
                                                        || result
                                                                == ZLinkObjectCommitResult
                                                                        .ALREADY_COMMITTED)
                                // Whatever the Store has recorded when the terminal is found via
                                // recovery, this Spot never opens unless the stored terminal
                                // matches ours (§7, §10).
                                .thenCompose(
                                        settled -> {
                                            boolean confirmed =
                                                    settled.outcome()
                                                                    == ZLinkTargetReservation
                                                                            .SettleOutcome.APPLIED
                                                            || (settled.outcome()
                                                                            == ZLinkTargetReservation
                                                                                    .SettleOutcome
                                                                                    .TERMINAL_FOUND
                                                                    && java.util.Arrays.equals(
                                                                            settled
                                                                                    .terminalEnvelope(),
                                                                            envelope));
                                            if (!confirmed) {
                                                if (settled.outcome()
                                                        == ZLinkTargetReservation.SettleOutcome
                                                                .TERMINAL_FOUND) {
                                                    finishReservation(reservation);
                                                }
                                                if (settled.outcome()
                                                        == ZLinkTargetReservation.SettleOutcome
                                                                .LEASE_ENDED) {
                                                    return outcomeUnconfirmed(creation);
                                                }
                                                return lifecycle
                                                        .discardReserved(prepared)
                                                        .handle(
                                                                (ignored, cleanupFailure) ->
                                                                        (Void) null)
                                                        .thenCompose(
                                                                ignored ->
                                                                        settled.outcome()
                                                                                        == ZLinkTargetReservation
                                                                                                .SettleOutcome
                                                                                                .TERMINAL_FOUND
                                                                                ? replayTerminal(
                                                                                        request,
                                                                                        settled
                                                                                                .terminalEnvelope())
                                                                                : CompletableFuture
                                                                                        .failedFuture(
                                                                                                createMoving(
                                                                                                        "User Spot"
                                                                                                                + " reservation"
                                                                                                                + " changed")));
                                            }
                                            finishReservation(reservation);
                                            var readySnapshot =
                                                    new ZLinkAuthorityStored(
                                                                    reservation.storeVersion(),
                                                                    ready,
                                                                    reservation.objectGeneration(),
                                                                    reservation
                                                                            .authorityOwnerGeneration(),
                                                                    reservation
                                                                            .targetOwner()
                                                                            .ownerId(),
                                                                    reservation
                                                                            .targetOwner()
                                                                            .leaseGeneration(),
                                                                    new ZLinkPlacementAllocation(
                                                                            ZLinkPlacementAllocationState
                                                                                    .ACTIVE,
                                                                            ZLinkPlacementObjectKind
                                                                                    .USER_SPOT,
                                                                            request.intent()
                                                                                    .stableType(),
                                                                            reservation
                                                                                    .targetDescriptor(),
                                                                            reservation
                                                                                    .targetDescriptorLifecycleGeneration(),
                                                                            ZLinkPlacementCapacityBundle
                                                                                    .spot(
                                                                                            ZLinkPlacementObjectKind
                                                                                                    .USER_SPOT,
                                                                                            request.intent()
                                                                                                    .stableType(),
                                                                                            1)),
                                                                    Instant.now())
                                                            .snapshot(reservation.authorityKey());
                                            return lifecycle
                                                    .publishReserved(prepared, readySnapshot)
                                                    .thenApply(
                                                            ignored -> {
                                                                node.rememberSpotAuthority(
                                                                        new ZLinkInternalMeshNode
                                                                                .SpotAuthorityRoute(
                                                                                request.intent()
                                                                                        .spotId(),
                                                                                reservation
                                                                                        .objectGeneration(),
                                                                                node.status()
                                                                                        .routingId(),
                                                                                node.status()
                                                                                        .lifecycleGeneration(),
                                                                                reservation
                                                                                        .authorityOwnerGeneration(),
                                                                                reservation
                                                                                        .targetOwner()
                                                                                        .leaseGeneration(),
                                                                                reservation
                                                                                        .targetOwner()
                                                                                        .ownerId(),
                                                                                meshName,
                                                                                reservation
                                                                                        .storeVersion()));
                                                                return response(
                                                                        ZLinkServiceM6BWireCodec
                                                                                .UserSpotCreateResult
                                                                                .CREATED,
                                                                        request,
                                                                        reservation
                                                                                .objectGeneration(),
                                                                        reply);
                                                            });
                                        })
                                .exceptionallyCompose(
                                        failure -> {
                                            Throwable cause = unwrap(failure);
                                            if (creation != null
                                                    && !(cause
                                                            instanceof
                                                            ZLinkTargetReservation
                                                                    .OutcomeUnconfirmedException)) {
                                                creation.abandonUnconfirmedReady();
                                            }
                                            return lifecycle
                                                    .discardReserved(prepared)
                                                    .handle(
                                                            (ignored, cleanupFailure) ->
                                                                    (Void) null)
                                                    .thenCompose(
                                                            ignored ->
                                                                    CompletableFuture.failedFuture(
                                                                            cause));
                                        });
        return creation == null ? publish.get() : creation.publishSpot(reservation, publish);
    }

    private CompletionStage<ZLinkTargetReservation.SettleResult> abort(
            ZLinkObjectReservation reservation, Creation creation) {
        if (!ownsLive(reservation, creation)) {
            return authorityStore
                    .abort(reservation, OPEN)
                    .thenApply(
                            result -> {
                                if (result != ZLinkObjectAbortResult.STALE) {
                                    finishReservation(reservation);
                                    return ZLinkTargetReservation.SettleResult.APPLIED;
                                }
                                return ZLinkTargetReservation.SettleResult.RESERVATION_ENDED;
                            });
        }
        return ZLinkTargetReservation.settle(
                        authorityStore,
                        reservation,
                        null,
                        () -> ownsLive(reservation, creation),
                        creation == null ? null : creation.lostSignal(),
                        current ->
                                authorityStore.abort(current, () -> !ownsLive(current, creation)),
                        status -> status != ZLinkObjectAbortResult.STALE)
                .thenApply(
                        settled -> {
                            if (settled.outcome() == ZLinkTargetReservation.SettleOutcome.APPLIED) {
                                finishReservation(reservation);
                            }
                            return settled;
                        });
    }

    private ZLinkInternalMeshNode.UserSpotCreateResponse response(
            ZLinkServiceM6BWireCodec.UserSpotCreateResult result,
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            long generation,
            ZLinkMessage reply) {
        if (reply == null) {
            return new ZLinkInternalMeshNode.UserSpotCreateResponse(
                    result, request.intent().spotId(), generation, List.of());
        }
        var encoded = ZLinkPayloadEncoding.encode(serializer, reply);
        try (var payload = encoded.payload()) {
            return new ZLinkInternalMeshNode.UserSpotCreateResponse(
                    result,
                    request.intent().spotId(),
                    generation,
                    List.of(Message.from(ZLinkFrameworkMultipartView.buffer(payload, 0))),
                    encoded.contentType());
        }
    }

    private static ZLinkUserSpotOperationException closeConflict(int failureCode, String message) {
        return new ZLinkUserSpotOperationException(TERMINAL_CONFLICT, failureCode, message);
    }

    private static ZLinkFrameworkException routeNotConnected(String message) {
        return ZLinkRequestFailureMapping.receivedFailure(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                message,
                FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE,
                Map.of());
    }

    private static ZLinkFrameworkException createMoving(String message) {
        return ZLinkRequestFailureMapping.receivedFailure(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                message,
                FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE,
                Map.of());
    }

    private static ZLinkFrameworkException createStale(String message) {
        return ZLinkRequestFailureMapping.receivedFailure(
                ZLinkFrameworkErrorKind.INVALID_OPERATION,
                message,
                FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE,
                Map.of());
    }

    private static <T> CompletionStage<T> failed(
            int terminalResult, int failureCode, String message) {
        return CompletableFuture.failedFuture(
                new ZLinkUserSpotOperationException(terminalResult, failureCode, message));
    }

    private CompletionStage<Void> awaitOwnerAdmission(Creation creation, long deadlineUnixMs) {
        if (creation != null) return creation.awaitOpen(deadlineUnixMs);
        try {
            runtime.ensureOwnerAdmissionOpen();
            return CompletableFuture.completedFuture(null);
        } catch (ZLinkFrameworkException closed) {
            return CompletableFuture.failedFuture(closed);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private record Admission(
            ZLinkObjectReservation reservation, RelocatableSpotFactory<?> factory) {}
}
