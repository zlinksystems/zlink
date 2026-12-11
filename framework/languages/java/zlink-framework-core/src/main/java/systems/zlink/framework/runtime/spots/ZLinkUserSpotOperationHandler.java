package systems.zlink.framework.runtime.spots;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;
import static systems.zlink.framework.runtime.protocol.ServiceWireConstants.FRAMEWORK_ERROR_SPOT_CREATE_FAILED;
import static systems.zlink.framework.runtime.protocol.ServiceWireConstants.FRAMEWORK_ERROR_SPOT_GENERATION_STALE;
import static systems.zlink.framework.runtime.protocol.ServiceWireConstants.FRAMEWORK_ERROR_SPOT_MOVING;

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
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.backend.ZLinkUserSpotOperationException;
import systems.zlink.framework.runtime.internal.configuration.ZLinkObjectFactoryRegistration.RelocatableSpotFactory;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementCapacityBundle;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkServiceAuthorityPayloadCodec;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkMessagePayloads;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;

import java.time.Instant;
import java.util.Arrays;
import java.util.List;
import java.util.Map;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.atomic.AtomicReference;

final class ZLinkUserSpotOperationHandler
        implements ZLinkInternalMeshNode.UserSpotOperationHandler {
    private volatile Runnable afterCloseAuthorityDeletedForTest = () -> {};
    private static final int TERMINAL_REQUEST_FAILED = RequestResult.INTERNAL_ERROR.value();
    // Schema terminal-failure-integrity pairs moving/stale failures with conflict (107).
    // Generic activation InvalidOperation uses invalidState (111) in the failure mapper.
    private static final int TERMINAL_CONFLICT = RequestResult.CONFLICT.value();
    private static final int FAILURE_SPOT_CREATE_FAILED = (int) FRAMEWORK_ERROR_SPOT_CREATE_FAILED;
    private static final byte[] INVALID_REQUEST_TERMINAL =
            new ZLinkServiceM6BWireCodec()
                    .encodeCreationOperationTerminal(
                            new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                                    TERMINAL_REQUEST_FAILED,
                                    FAILURE_SPOT_CREATE_FAILED,
                                    null,
                                    null));
    private static final int FAILURE_SPOT_GENERATION_STALE =
            (int) FRAMEWORK_ERROR_SPOT_GENERATION_STALE;
    private static final int FAILURE_SPOT_MOVING = (int) FRAMEWORK_ERROR_SPOT_MOVING;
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
        // MeshNode §5.1: the received create holds one activation admission until its terminal.
        return activationAdmission.admit(
                "User Spot '" + request.intent().spotId() + "'", () -> createAdmitted(request));
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> createAdmitted(
            ZLinkInternalMeshNode.UserSpotCreateRequest request) {
        String key = ZLinkAuthorityKeyCodec.spot(request.intent().spotId());
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        return authorityStore
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        terminal -> {
                            if (terminal instanceof ZLinkCreationTerminalFound found) {
                                return replayTerminal(request, found.terminalEnvelope());
                            }
                            return authorityStore
                                    .read(key, OPEN)
                                    .thenCompose(
                                            read -> {
                                                if (!(read
                                                        instanceof
                                                        ZLinkAuthoritySnapshot snapshot)) {
                                                    return failed(
                                                            TERMINAL_CONFLICT,
                                                            FAILURE_SPOT_MOVING,
                                                            "User Spot reservation is missing");
                                                }
                                                Admission admission =
                                                        validate(request, key, snapshot);
                                                var beforeCallback =
                                                        checkBeforeCallback(request, admission);
                                                if (beforeCallback != null) {
                                                    return beforeCallback;
                                                }
                                                return ZLinkCreationRequest.read(
                                                                authorityStore,
                                                                admission.pending(),
                                                                OPEN)
                                                        .thenCompose(
                                                                content -> {
                                                                    var expired =
                                                                            abortIfExpired(
                                                                                    request,
                                                                                    admission);
                                                                    if (expired != null) {
                                                                        return expired;
                                                                    }
                                                                    if (content.isEmpty()) {
                                                                        return failCreate(
                                                                                request,
                                                                                operation,
                                                                                admission
                                                                                        .reservation(),
                                                                                null);
                                                                    }
                                                                    ZLinkMessage createRequest;
                                                                    try {
                                                                        var application =
                                                                                payloads
                                                                                        .decodeApplicationPayload(
                                                                                                content
                                                                                                        .orElseThrow());
                                                                        createRequest =
                                                                                ZLinkMessage
                                                                                        .fromEncoded(
                                                                                                ZLinkEncodedPayload
                                                                                                        .from(
                                                                                                                application
                                                                                                                        .payload()),
                                                                                                serializer);
                                                                    } catch (
                                                                            IllegalArgumentException
                                                                                    invalid) {
                                                                        return failCreate(
                                                                                request,
                                                                                operation,
                                                                                admission
                                                                                        .reservation(),
                                                                                invalid);
                                                                    }
                                                                    return prepare(
                                                                            request,
                                                                            operation,
                                                                            snapshot,
                                                                            admission,
                                                                            createRequest);
                                                                });
                                            });
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> checkBeforeCallback(
            ZLinkInternalMeshNode.UserSpotCreateRequest request, Admission admission) {
        if (admission.factory() == null) {
            return abortCreation(
                    admission.reservation(),
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.NOT_CONFIGURED,
                            "User Spot factory is not configured"));
        }
        return abortIfExpired(request, admission);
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
            ZLinkAuthoritySnapshot snapshot,
            Admission admission,
            ZLinkMessage createRequest) {
        @SuppressWarnings("unchecked")
        Class<? extends ZLinkSpot<?>> spotType =
                (Class<? extends ZLinkSpot<?>>) admission.factory().spotType();
        return lifecycle
                .prepareReserved(
                        meshName,
                        spotType,
                        request.intent().spotId(),
                        snapshot.objectGeneration(),
                        createRequest,
                        request.intent().deadlineUnixMs())
                .handle(
                        (prepared, failure) -> {
                            if (failure == null) {
                                return finish(request, operation, snapshot, admission, prepared)
                                        .exceptionallyCompose(
                                                finishFailure ->
                                                        abortCreation(
                                                                admission.reservation(),
                                                                unwrap(finishFailure)));
                            }
                            var cause = unwrap(failure);
                            if (ZLinkObjectCreationDeadline.isCancellation(cause)) {
                                if (cause instanceof CancellationException) {
                                    cause =
                                            new ZLinkFrameworkException(
                                                    ZLinkFrameworkErrorKind.SHUTTING_DOWN,
                                                    "User Spot creation was cancelled",
                                                    cause);
                                }
                                return abortCreation(admission.reservation(), cause);
                            }
                            if (cause instanceof ZLinkFrameworkException) {
                                return abortCreation(admission.reservation(), cause);
                            }
                            if (cause
                                    instanceof
                                    ZLinkSpotActivationFactory.CreateApplicationFailure
                                            applicationFailure) {
                                cause = applicationFailure.getCause();
                            }
                            return failCreate(request, operation, admission.reservation(), cause);
                        })
                .thenCompose(stage -> stage);
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> failCreate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            Throwable cause) {
        var terminal =
                new ZLinkCreationOperationTerminal(
                        operation,
                        reservation,
                        ZLinkCreationTerminalState.FAILED,
                        INVALID_REQUEST_TERMINAL,
                        Instant.ofEpochMilli(request.intent().deadlineUnixMs())
                                .plus(ZLinkCreationOperationTerminal.RETENTION));
        return authorityStore
                .abort(reservation, terminal, OPEN)
                .thenCompose(
                        result -> {
                            if (result == ZLinkObjectAbortResult.ABORTED) {
                                return CompletableFuture.failedFuture(
                                        ZLinkRequestFailureMapping.receivedFailure(
                                                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                                                "User Spot creation failed",
                                                FAILURE_SPOT_CREATE_FAILED,
                                                Map.of(),
                                                cause));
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
                                                moving("User Spot reservation changed")));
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
                var frame = decoded.applicationPayloadFrame();
                ZLinkMessage reply =
                        frame == null
                                ? null
                                : ZLinkMessage.fromEncoded(
                                        ZLinkEncodedPayload.from(
                                                payloads.decodeApplicationPayload(frame).payload()),
                                        serializer);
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
                    (int)
                            systems.zlink.framework.runtime.protocol.ServiceWireConstants
                                    .FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR,
                    "Invalid retained User Spot creation terminal");
        }
        return failed(
                RequestResult.PROTOCOL_ERROR.value(),
                (int)
                        systems.zlink.framework.runtime.protocol.ServiceWireConstants
                                .FRAMEWORK_ERROR_REQUEST_PROTOCOL_ERROR,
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
                        : activation.context.enqueueClose(
                                () -> closeOnLifecycle(activation, fence, deadline));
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
                                                    () -> moving("invalid User Spot authority"));
                            if (snapshot.objectGeneration() != fence.objectGeneration()) {
                                throw stale("User Spot generation is stale");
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
                                throw moving("User Spot owner fence has changed");
                            }
                            if (authority.state()
                                    == ZLinkServiceAuthorityPayloadCodec.State.CLOSING) {
                                var closing =
                                        runtime.retainedClose(
                                                fence.spotId(),
                                                fence.objectGeneration(),
                                                fence.authorityOwnerGeneration());
                                if (closing == null || closing.commandFence() == null) {
                                    return failed(
                                            TERMINAL_CONFLICT,
                                            FAILURE_SPOT_MOVING,
                                            "Closing User Spot is missing its owner coordinator");
                                }
                                return runClose(closeOwner, closing);
                            }
                            if (authority.state()
                                    != ZLinkServiceAuthorityPayloadCodec.State.READY) {
                                throw moving("User Spot is moving");
                            }
                            ZLinkSpotLifecycle.CloseReadiness readiness =
                                    lifecycle.closeReadiness(
                                            fence.spotId(), fence.objectGeneration());
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.HAS_ACTORS) {
                                return CompletableFuture.completedFuture(false);
                            }
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.LOCAL_MISSING) {
                                return failed(
                                        TERMINAL_CONFLICT,
                                        FAILURE_SPOT_MOVING,
                                        "Ready User Spot is missing local admission");
                            }
                            if (readiness == ZLinkSpotLifecycle.CloseReadiness.GENERATION_STALE) {
                                return failed(
                                        TERMINAL_CONFLICT,
                                        FAILURE_SPOT_GENERATION_STALE,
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
                                return failed(
                                        TERMINAL_CONFLICT,
                                        FAILURE_SPOT_MOVING,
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
                                                                                            closingVersion
                                                                                                    .set(
                                                                                                            committed
                                                                                                                    .storeVersion());
                                                                                            return CompletableFuture
                                                                                                    .completedFuture(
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
                                                                                                            moving(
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
                                                                                                .thenApply(
                                                                                                        write -> {
                                                                                                            if (!(write
                                                                                                                    instanceof
                                                                                                                    ZLinkAuthorityStored
                                                                                                                            stored)) {
                                                                                                                throw moving(
                                                                                                                        "User Spot"
                                                                                                                                + " authority"
                                                                                                                                + " changed"
                                                                                                                                + " before"
                                                                                                                                + " Closing");
                                                                                                            }
                                                                                                            closingVersion
                                                                                                                    .set(
                                                                                                                            stored
                                                                                                                                    .storeVersion());
                                                                                                            return true;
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
                                                                                                                                        closingVersion
                                                                                                                                                .set(
                                                                                                                                                        committed
                                                                                                                                                                .storeVersion());
                                                                                                                                        coordinatorOwner
                                                                                                                                                .get()
                                                                                                                                                .markCommitted();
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
                                                                                    failure)));
                            coordinatorOwner.set(coordinator);
                            return runClose(
                                    activation,
                                    new ZLinkSpotRuntime.RetainedClose(
                                            coordinator, fence, closingVersion::get, null));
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
                        && rejected.failureCode() == FAILURE_SPOT_MOVING;
        if (coordinator.finished()
                || isDefinitelyUncommitted(coordinator, failure)
                || ownerChanged) {
            runtime.releaseClosingCoordinator(retained);
        }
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
                                throw moving("User Spot authority changed while closing");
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
                                                    throw moving(
                                                            "User Spot authority changed while closing");
                                                }
                                            });
                        })
                .thenRun(() -> afterCloseAuthorityDeletedForTest.run());
    }

    private CompletionStage<ZLinkInternalMeshNode.UserSpotCreateResponse> finish(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            ZLinkAuthoritySnapshot snapshot,
            Admission admission,
            ZLinkSpotLifecycle.PreparedUserSpot prepared) {
        if (prepared.existing()) {
            return CompletableFuture.completedFuture(
                    response(
                            ZLinkServiceM6BWireCodec.UserSpotCreateResult.EXISTING,
                            request,
                            snapshot.objectGeneration(),
                            null));
        }
        try {
            runtime.ensureOwnerAdmissionOpen();
        } catch (ZLinkFrameworkException failure) {
            return SpotActivationBase.finishCleanup(failure, lifecycle.discardReserved(prepared))
                    .thenApply(ignored -> null);
        }
        ZLinkMessage reply = prepared.created().response().reply();
        if (!prepared.created().response().accepted()) {
            byte[] frame =
                    reply == null
                            ? null
                            : payloads.encodeApplicationPayload(
                                    new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                            "zlink.spot-create-reply",
                                            LEGACY_JSON_CONTENT_TYPE,
                                            reply.toEncodedPayload(serializer).bytes()));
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
                                    .plus(ZLinkCreationOperationTerminal.RETENTION));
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
        return authorityStore
                .commit(admission.reservation(), ready, request.intent().deadlineUnixMs())
                .thenCompose(
                        result -> {
                            if (result != ZLinkObjectCommitResult.COMMITTED
                                    && result != ZLinkObjectCommitResult.ALREADY_COMMITTED) {
                                return SpotActivationBase.finishCleanup(
                                                stale(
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
                                    .publishReserved(prepared)
                                    .thenApply(
                                            ignored -> {
                                                node.rememberSpotAuthority(
                                                        new ZLinkInternalMeshNode
                                                                .SpotAuthorityRoute(
                                                                request.intent().spotId(),
                                                                snapshot.objectGeneration(),
                                                                node.status().routingId(),
                                                                node.status().lifecycleGeneration(),
                                                                snapshot.authorityOwnerGeneration(),
                                                                snapshot.ownerLeaseGeneration(),
                                                                snapshot.ownerId(),
                                                                meshName,
                                                                snapshot.storeVersion()));
                                                return response(
                                                        ZLinkServiceM6BWireCodec
                                                                .UserSpotCreateResult.CREATED,
                                                        request,
                                                        snapshot.objectGeneration(),
                                                        reply);
                                            });
                        });
    }

    private Admission validate(
            ZLinkInternalMeshNode.UserSpotCreateRequest request,
            String key,
            ZLinkAuthoritySnapshot snapshot) {
        var fence = request.intent().reservation();
        var allocation = snapshot.allocation();
        var pending =
                snapshot.pendingCreation()
                        .orElseThrow(() -> moving("User Spot creation projection is missing"));
        if (!pending.reservationId().equals(fence.reservationId())) {
            throw moving("stale User Spot create reservation");
        }
        var authority =
                authorities
                        .decode(snapshot.payload())
                        .orElseThrow(() -> stale("invalid User Spot authority"));
        var factory = factories.get(request.intent().stableType());
        require(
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
                                                Math.toIntExact(fence.pendingCapacityDelta()))),
                "stale User Spot create reservation");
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

    private static void require(boolean condition, String message) {
        if (!condition) {
            throw stale(message);
        }
    }

    private static ZLinkUserSpotOperationException moving(String message) {
        return new ZLinkUserSpotOperationException(TERMINAL_CONFLICT, FAILURE_SPOT_MOVING, message);
    }

    private static ZLinkUserSpotOperationException stale(String message) {
        return new ZLinkUserSpotOperationException(
                TERMINAL_CONFLICT, FAILURE_SPOT_GENERATION_STALE, message);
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
