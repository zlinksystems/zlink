package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_GENERATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_SPOT_MOVING_VALUE;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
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
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableSpotFactory;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationClosingRace.UncertainClosingOutcome;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;

import java.time.Instant;
import java.util.List;
import java.util.Map;
import java.util.Optional;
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
            return create(request, operation, null, closed);
        }
        // The operation can end before the factory does.
        var created = create(request, operation, creation, null);
        return creation == null ? created : creation.untilLost(created);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request, Creation acceptedCreation) {
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        var created = create(request, operation, acceptedCreation, null);
        return acceptedCreation.untilLost(created);
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> create(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkFrameworkException closed) {
        return authorityStore
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        terminal ->
                                terminal instanceof ZLinkCreationTerminalFound found
                                        ? replayTerminal(request, found.terminalEnvelope())
                                        : createWithoutTerminal(
                                                request, operation, creation, closed));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> createWithoutTerminal(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkFrameworkException closed) {
        var intent = request.intent();
        var key = ZLinkAuthorityKeyCodec.spot(intent.spotId());
        return authorityStore
                .read(key, OPEN)
                .thenCompose(
                        read -> {
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return CompletableFuture.failedFuture(
                                        createMoving("User Spot reservation is missing"));
                            }
                            long generation = intent.reservation().objectGeneration();
                            if (snapshot.allocation().objectKind()
                                            == ZLinkPlacementObjectKind.USER_SPOT
                                    && snapshot.objectGeneration() == generation
                                    && snapshot.steadyReady()) {
                                return CompletableFuture.completedFuture(
                                        response(
                                                ZLinkServiceM6BWireCodec.UserSpotCreateResult
                                                        .CREATED,
                                                request,
                                                generation,
                                                null));
                            }
                            var admission = validate(request, key, snapshot);
                            if (closed != null)
                                return abortCreation(admission.reservation(), closed);
                            if (creation != null) {
                                creation.reservedAs(admission.reservation());
                                try {
                                    creation.requireHeld(admission.reservation().targetOwner());
                                } catch (ZLinkFrameworkException lost) {
                                    return abortCreation(admission.reservation(), lost);
                                }
                            }
                            if (creation != null) {
                                var previous =
                                        creation.previousSpot(
                                                admission.reservation(), intent.deadlineUnixMs());
                                if (previous != null)
                                    return previous.exceptionallyCompose(
                                                    failure ->
                                                            abortCreation(
                                                                            admission.reservation(),
                                                                            failure)
                                                                    .thenApply(
                                                                            ignored -> (Void) null))
                                            .thenCompose(
                                                    ignored ->
                                                            createWithoutTerminal(
                                                                    request, operation, creation,
                                                                    closed));
                            }
                            return activationAdmission.admit(
                                    "User Spot '" + intent.spotId() + "'",
                                    () ->
                                            readReserved(
                                                    request, operation, creation, snapshot,
                                                    admission),
                                    full -> abortCreation(admission.reservation(), full));
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> readReserved(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
            Admission admission) {
        var expired = abortIfExpired(request, admission);
        if (expired != null) {
            return expired;
        }
        if (admission.factory() == null) {
            return abortCreation(
                    admission.reservation(),
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                            "User Spot factory is not configured"));
        }
        return ZLinkCreationRequest.read(authorityStore, admission.pending(), OPEN)
                .handle(
                        (stored, failure) ->
                                failure == null
                                        ? createFromRecord(
                                                request, operation, creation, snapshot, admission,
                                                stored)
                                        : abortCreation(admission.reservation(), unwrap(failure)))
                .thenCompose(stage -> stage);
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> createFromRecord(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
            Admission admission,
            Optional<byte[]> stored) {
        var expired = abortIfExpired(request, admission);
        if (expired != null) {
            return expired;
        }
        return awaitOwnerAdmission(creation, request.intent().deadlineUnixMs())
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure -> {
                            if (failure != null)
                                return abortCreation(admission.reservation(), unwrap(failure));
                            ZLinkMessage createRequest;
                            try {
                                var application =
                                        payloads.decodeApplicationPayload(
                                                stored.orElseThrow(
                                                        () ->
                                                                new IllegalArgumentException(
                                                                        "Invalid creation request record")));
                                createRequest =
                                        ZLinkMessage.fromEncoded(
                                                ZLinkEncodedPayload.from(application.payload()),
                                                serializer);
                            } catch (IllegalArgumentException invalid) {
                                return failCreate(
                                        request, operation, admission.reservation(), invalid);
                            }
                            return prepare(
                                    request,
                                    operation,
                                    creation,
                                    snapshot,
                                    admission,
                                    createRequest);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> abortIfExpired(
            ZLinkInternalMeshNode.UserSpotCreateRequest request, Admission admission) {
        return System.currentTimeMillis() >= request.intent().deadlineUnixMs()
                ? abortCreation(admission.reservation(), ZLinkObjectCreationDeadline.exceeded(null))
                : null;
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> abortCreation(
            ZLinkObjectReservation reservation, Throwable failure) {
        return abort(reservation).thenCompose(ignored -> CompletableFuture.failedFuture(failure));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> prepare(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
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
                                        snapshot.objectGeneration(),
                                        createRequest,
                                        request.intent().deadlineUnixMs()))
                .thenCompose(
                        prepared ->
                                finish(request, operation, creation, snapshot, admission, prepared))
                .exceptionallyCompose(
                        failure -> {
                            var cause = unwrap(failure);
                            if (cause
                                    instanceof ZLinkObjectCreationDeadline.ApplicationFailure app) {
                                return failCreate(
                                        request,
                                        operation,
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
                            return abortCreation(admission.reservation(), cause);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> failCreate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            Throwable cause) {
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
        return authorityStore
                .abort(reservation, terminal, OPEN)
                .thenCompose(
                        result -> {
                            if (result == ZLinkObjectAbortResult.ABORTED) {
                                return CompletableFuture.failedFuture(failure);
                            }
                            return replayAfterConflict(request, operation);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> replayAfterConflict(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation) {
        return authorityStore
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        read ->
                                read instanceof ZLinkCreationTerminalFound found
                                        ? replayTerminal(request, found.terminalEnvelope())
                                        : CompletableFuture.failedFuture(
                                                createMoving("User Spot reservation changed")));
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
            if (decoded.creation().result()
                    == ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED) {
                var frame = decoded.applicationPayload();
                ZLinkMessage reply =
                        frame == null
                                ? null
                                : ZLinkMessage.fromEncoded(
                                        ZLinkEncodedPayload.from(frame.payload()), serializer);
                return CompletableFuture.completedFuture(
                        response(
                                ZLinkServiceM6BWireCodec.UserSpotCreateResult.REJECTED,
                                request,
                                request.intent().reservation().objectGeneration(),
                                reply));
            }
        } catch (IllegalArgumentException undecodable) {
            return failed(
                    RequestResult.PROTOCOL_ERROR.value(),
                    FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                    "Invalid retained User Spot creation terminal");
        }
        return failed(
                RequestResult.PROTOCOL_ERROR.value(),
                FRAMEWORK_ERROR_CODE_REQUEST_PROTOCOL_ERROR_VALUE,
                "Unexpected retained User Spot creation result");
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
                                                                                                            .get()))),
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
                                                            "User Spot authority changed while closing");
                                                }
                                            });
                        })
                .thenRun(() -> afterCloseAuthorityDeletedForTest.run());
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> finish(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
            Admission admission,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        return awaitOwnerAdmission(creation, request.intent().deadlineUnixMs())
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure ->
                                failure == null
                                        ? finishAfterOpen(
                                                request, operation, creation, snapshot, admission,
                                                prepared)
                                        : SpotActivationBase.finishCleanup(
                                                        unwrap(failure),
                                                        lifecycle.discardReserved(prepared))
                                                .thenApply(
                                                        ignored ->
                                                                (ZLinkInternalMeshNode
                                                                                .UserSpotCreateResponse)
                                                                        null));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> finishAfterOpen(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
            Admission admission,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        try {
            // §5.1: a result under an ended lease is neither recorded nor used.
            if (creation != null) creation.requireHeld(admission.reservation().targetOwner());
        } catch (ZLinkFrameworkException failure) {
            return SpotActivationBase.finishCleanup(failure, lifecycle.discardReserved(prepared))
                    .thenApply(ignored -> null);
        }
        ZLinkMessage reply = prepared.created().response().reply();
        if (!prepared.created().response().accepted()) {
            ZLinkServiceM6AWireCodec.ApplicationPayload frame =
                    reply == null
                            ? null
                            : new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                    "zlink.spot-create-reply",
                                    LEGACY_JSON_CONTENT_TYPE,
                                    reply.toEncodedPayload(serializer).bytes());
            byte[] envelope =
                    wire.encodeCreationOperationTerminal(
                            new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                    RequestResult.OK.value(),
                                    0,
                                    new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                            ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                                            null),
                                    frame));
            var terminal =
                    new ZLinkCreationOperationTerminal(
                            operation,
                            admission.reservation(),
                            ZLinkCreationTerminalState.REJECTED,
                            envelope,
                            Instant.ofEpochMilli(request.intent().deadlineUnixMs())
                                    .plus(ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION));
            return lifecycle
                    .discardReserved(prepared)
                    .thenCompose(
                            ignored ->
                                    authorityStore.reject(admission.reservation(), terminal, OPEN))
                    .thenCompose(
                            result ->
                                    result == ZLinkObjectRejectResult.REJECTED
                                            ? replayTerminal(request, envelope)
                                            : replayAfterConflict(request, operation));
        }
        byte[] ready =
                authorities.encodeUser(
                        ZLinkServiceAuthorityPayloadCodec.State.READY,
                        request.intent().stableType(),
                        request.intent().spotId(),
                        snapshot.ownerId(),
                        snapshot.ownerLeaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        node.status().lifecycleGeneration());
        if (System.currentTimeMillis() >= request.intent().deadlineUnixMs()) {
            return SpotActivationBase.finishCleanup(
                            ZLinkObjectCreationDeadline.exceeded(null),
                            lifecycle.discardReserved(prepared))
                    .thenApply(ignored -> null);
        }
        Supplier<CompletionStage<ZLinkObjectCommitResult>> write =
                () -> authorityStore.commit(admission.reservation(), ready, OPEN);
        Supplier<CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse>> publish =
                () ->
                        (creation == null ? write.get() : creation.writeReady(write))
                                // Whatever the Store has recorded, this Spot never opens (§10).
                                .exceptionallyCompose(
                                        unanswered ->
                                                SpotActivationBase.finishCleanup(
                                                                unanswered,
                                                                lifecycle.discardReserved(prepared))
                                                        .thenApply(
                                                                ignored ->
                                                                        (ZLinkObjectCommitResult)
                                                                                null))
                                .thenCompose(
                                        result -> {
                                            if (result != ZLinkObjectCommitResult.COMMITTED
                                                    && result
                                                            != ZLinkObjectCommitResult
                                                                    .ALREADY_COMMITTED) {
                                                return SpotActivationBase.finishCleanup(
                                                                createStale(
                                                                        "User Spot Ready commit lost its"
                                                                                + " reservation"),
                                                                lifecycle.discardReserved(prepared))
                                                        .thenApply(
                                                                ignored ->
                                                                        (ZLinkInternalMeshNode
                                                                                        .UserSpotCreateResponse)
                                                                                null);
                                            }
                                            return lifecycle
                                                    .publishReserved(
                                                            prepared,
                                                            ZLinkAuthorityStored.created(
                                                                            snapshot, ready)
                                                                    .snapshot(
                                                                            admission
                                                                                    .reservation()
                                                                                    .authorityKey()))
                                                    .thenApply(
                                                            ignored -> {
                                                                node.rememberSpotAuthority(
                                                                        new ZLinkInternalMeshNode
                                                                                .SpotAuthorityRoute(
                                                                                request.intent()
                                                                                        .spotId(),
                                                                                snapshot
                                                                                        .objectGeneration(),
                                                                                node.status()
                                                                                        .routingId(),
                                                                                node.status()
                                                                                        .lifecycleGeneration(),
                                                                                snapshot
                                                                                        .authorityOwnerGeneration(),
                                                                                snapshot
                                                                                        .ownerLeaseGeneration(),
                                                                                snapshot.ownerId(),
                                                                                meshName,
                                                                                snapshot
                                                                                        .storeVersion()));
                                                                return response(
                                                                        ZLinkServiceM6BWireCodec
                                                                                .UserSpotCreateResult
                                                                                .CREATED,
                                                                        request,
                                                                        snapshot.objectGeneration(),
                                                                        reply);
                                                            });
                                        });
        return creation == null
                ? publish.get()
                : creation.publishSpot(admission.reservation(), publish);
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

    private Admission validate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            String key,
            ZLinkAuthoritySnapshot snapshot) {
        var fence = request.intent().reservation();
        var allocation = snapshot.allocation();
        var pending =
                snapshot.pendingCreation()
                        .orElseThrow(
                                () -> createMoving("User Spot creation projection is missing"));
        if (!pending.reservationId().equals(fence.reservationId())) {
            throw createMoving("stale User Spot create reservation");
        }
        var authority =
                authorities
                        .decode(snapshot.payload())
                        .orElseThrow(() -> createStale("invalid User Spot authority"));
        var factory = factories.get(request.intent().stableType());
        boolean current =
                authority.user().isPresent()
                        && authority.state() == ZLinkServiceAuthorityPayloadCodec.State.CREATING
                        && authority.spotId().equals(request.intent().spotId())
                        && authority.stableType().equals(request.intent().stableType())
                        && authority.meshName().equals(meshName)
                        && authority.nodeRid().equals(node.status().routingId())
                        && authority.nodeGeneration() == node.status().lifecycleGeneration()
                        && allocation.state() == ZLinkPlacementAllocationState.PENDING
                        && allocation.objectKind() == ZLinkPlacementObjectKind.USER_SPOT
                        && allocation.stableType().equals(request.intent().stableType())
                        && allocation.descriptor().meshName().equals(meshName)
                        && allocation.descriptor().rid().equals(node.status().routingId())
                        && allocation.descriptorLifecycleGeneration()
                                == node.status().lifecycleGeneration()
                        && snapshot.storeVersion().equals(fence.storeVersion())
                        && snapshot.objectGeneration() == fence.objectGeneration()
                        && snapshot.authorityOwnerGeneration() == fence.authorityOwnerGeneration()
                        && snapshot.ownerId().equals(fence.targetOwnerId())
                        && snapshot.ownerLeaseGeneration() == fence.targetOwnerLeaseGeneration()
                        && fence.targetNodeRid().equals(node.status().routingId())
                        && fence.targetNodeGeneration() == node.status().lifecycleGeneration()
                        && allocation
                                .capacityBundle()
                                .equals(
                                        ZLinkPlacementCapacityBundle.spot(
                                                ZLinkPlacementObjectKind.USER_SPOT,
                                                request.intent().stableType(),
                                                Math.toIntExact(fence.pendingCapacityDelta())));
        if (!current) {
            throw createMoving("stale User Spot create reservation");
        }
        return new Admission(
                new ZLinkObjectReservation(
                        key,
                        snapshot.storeVersion(),
                        snapshot.objectGeneration(),
                        snapshot.authorityOwnerGeneration(),
                        fence.reservationId(),
                        allocation.descriptor(),
                        allocation.descriptorLifecycleGeneration(),
                        new ZLinkLocationOwnerToken(
                                snapshot.ownerId(), snapshot.ownerLeaseGeneration())),
                pending,
                factory);
    }

    private CompletionStage<ZLinkObjectAbortResult> abort(ZLinkObjectReservation reservation) {
        return authorityStore.abort(reservation, OPEN);
    }

    private ZLinkInternalMeshNode.UserSpotCreateResponse response(
            ZLinkServiceM6BWireCodec.UserSpotCreateResult result,
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            long generation,
            ZLinkMessage reply) {
        List<Message> parts =
                reply == null
                        ? List.of()
                        : List.of(ZLinkMessagePayloads.message(reply, serializer));
        return new ZLinkInternalMeshNode.UserSpotCreateResponse(
                result, request.intent().spotId(), generation, parts);
    }

    private static ZLinkUserSpotOperationException closeConflict(int failureCode, String message) {
        return new ZLinkUserSpotOperationException(TERMINAL_CONFLICT, failureCode, message);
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

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }

    private record Admission(
            ZLinkObjectReservation reservation,
            ZLinkPendingObjectCreation pending,
            RelocatableSpotFactory<?> factory) {}
}
