package systems.zlink.framework.runtime.actors;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE;
import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.ZLinkEncodedPayload;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.actors.ActorRef;
import systems.zlink.framework.actors.ZLinkActorCreateResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;
import systems.zlink.framework.locations.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration;
import systems.zlink.framework.runtime.internal.configuration.ZLinkReceivedPayload;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.locations.ZLinkPlacementTarget;
import systems.zlink.framework.runtime.internal.service.ZLinkFrameworkMultipartView;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6AWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceRuntimeRules;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.locations.ZLinkActorAuthorityPayloadCodec;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Creation;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission;
import systems.zlink.framework.runtime.messaging.ZLinkPayloadEncoding;
import systems.zlink.framework.spots.ZLinkSpotKind;

import java.nio.ByteBuffer;
import java.time.Duration;
import java.time.Instant;
import java.util.HashSet;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.Set;
import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.ExecutionException;
import java.util.concurrent.TimeUnit;
import java.util.function.Predicate;
import java.util.function.Supplier;

/** Owns the durable Actor creation reservation and terminal publication path. */
public final class ZLinkActorCreationCoordinator
        implements ZLinkActorRuntime.CreationSubmitter,
                ZLinkInternalMeshNode.ActorCreateOperationHandler {
    private static final long CONFLICT_RETRY_DELAY_MILLIS = 10;
    private static final ZLinkStoreCancellation OPEN = () -> false;

    private final String meshName;
    private final ZLinkInternalMeshNode node;
    private final ZLinkServiceOperationRegistry operations;
    private final ZLinkLocationRepository locations;
    private final ZLinkStoreLocationResolvers locationResolvers;
    private final ZLinkActorRuntime actors;
    private final ZLinkMessageSerializer serializer;
    private final ZLinkActivationAdmission activationAdmission;
    private final Predicate<String> acceptsNewActor;
    private final ZLinkActorAuthorityPayloadCodec authorities =
            new ZLinkActorAuthorityPayloadCodec();
    private final ZLinkServiceM6AWireCodec payloads = new ZLinkServiceM6AWireCodec();
    private final ZLinkServiceM6BWireCodec wire = new ZLinkServiceM6BWireCodec();
    private final ConcurrentHashMap<String, CompletableFuture<Void>> targetTails =
            new ConcurrentHashMap<>();

    public ZLinkActorCreationCoordinator(
            String meshName,
            ZLinkInternalMeshNode node,
            ZLinkServiceOperationRegistry operations,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkActorRuntime actors,
            ZLinkMessageSerializer serializer,
            ZLinkActivationAdmission activationAdmission,
            Predicate<String> acceptsNewActor) {
        this.meshName = Objects.requireNonNull(meshName, "meshName");
        this.node = Objects.requireNonNull(node, "node");
        this.operations = Objects.requireNonNull(operations, "operations");
        this.locations = Objects.requireNonNull(locations, "locations");
        this.locationResolvers = Objects.requireNonNull(locationResolvers, "locationResolvers");
        this.actors = Objects.requireNonNull(actors, "actors");
        this.serializer = Objects.requireNonNull(serializer, "serializer");
        this.activationAdmission =
                Objects.requireNonNull(activationAdmission, "activationAdmission");
        this.acceptsNewActor = Objects.requireNonNull(acceptsNewActor, "acceptsNewActor");
    }

    @Override
    public CompletionStage<ZLinkActorCreateResult> submit(
            String actorId,
            String actorType,
            ZLinkMessage createRequest,
            boolean getOrCreate,
            Duration timeout,
            Creation acceptedCreation) {
        var operation = newOperation();
        long deadline = Math.addExact(System.currentTimeMillis(), timeout.toMillis());
        var requestPayload =
                encodeApplicationPayload(
                        ZLinkServiceM6AWireCodec.CREATION_REQUEST_PACKET_NAME, createRequest);
        if (requestPayload.payload().length > ZLinkLocationStoreLimits.MAXIMUM_VALUE_BYTES) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor creation request exceeds 1 MiB"));
        }
        var caller =
                ZLinkServiceOperationRegistry.<ZLinkActorCreateResult>prepareOperation(
                        ZLinkServiceOperationIds.next());
        return operations.submit(
                caller,
                timeout,
                () ->
                        ZLinkObjectCreationDeadline.classify(
                                resumeOrCreate(
                                        operation,
                                        actorId,
                                        actorType,
                                        requestPayload,
                                        getOrCreate,
                                        deadline,
                                        Set.of(),
                                        caller,
                                        acceptedCreation),
                                deadline),
                ignored -> {});
    }

    private ZLinkCreationOperationIdentity newOperation() {
        UUID id = UUID.randomUUID();
        long high = id.getMostSignificantBits() & Long.MAX_VALUE;
        long low = id.getLeastSignificantBits() & Long.MAX_VALUE;
        if (high == 0 && low == 0) {
            low = 1;
        }
        return new ZLinkCreationOperationIdentity(
                node.status().routingId(), node.status().lifecycleGeneration(), high, low);
    }

    private CompletionStage<ZLinkActorCreateResult> resumeOrCreate(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            ZLinkServiceM6AWireCodec.ApplicationPayload requestPayload,
            boolean getOrCreate,
            long deadline,
            Set<ZLinkPlacementTarget> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        if (acceptedCreation != null) acceptedCreation.resumeSelection(terminal);
        if (ZLinkObjectCreationDeadline.isEnded(terminal, deadline)) {
            return ZLinkObjectCreationDeadline.ended(terminal, deadline);
        }
        ZLinkStoreCancellation cancellation =
                () -> ZLinkObjectCreationDeadline.isEnded(terminal, deadline);
        return actors.locations
                .settleEndedCreation(actorId)
                .thenCompose(
                        ignored -> {
                            if (cancellation.isCancellationRequested()) {
                                return ZLinkObjectCreationDeadline.ended(terminal, deadline);
                            }
                            return locations
                                    .read(ZLinkAuthorityKeyCodec.actor(actorId), cancellation)
                                    .thenCompose(
                                            current -> {
                                                if (current
                                                        instanceof
                                                        ZLinkAuthoritySnapshot snapshot) {
                                                    return handleExistingAuthority(
                                                            operation,
                                                            actorId,
                                                            actorType,
                                                            requestPayload,
                                                            getOrCreate,
                                                            deadline,
                                                            excludedTargets,
                                                            terminal,
                                                            snapshot,
                                                            acceptedCreation);
                                                }
                                                return createOnNewTarget(
                                                        operation,
                                                        actorId,
                                                        actorType,
                                                        requestPayload,
                                                        getOrCreate,
                                                        deadline,
                                                        excludedTargets,
                                                        terminal,
                                                        acceptedCreation);
                                            });
                        });
    }

    private CompletionStage<ZLinkActorCreateResult> handleExistingAuthority(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            ZLinkServiceM6AWireCodec.ApplicationPayload requestPayload,
            boolean getOrCreate,
            long deadline,
            Set<ZLinkPlacementTarget> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            ZLinkAuthoritySnapshot snapshot,
            Creation acceptedCreation) {
        var authority = snapshot.requireActor(actorId);
        if (!authority.actorId().equals(actorId) || !authority.stableType().equals(actorType)) {
            return CompletableFuture.failedFuture(
                    frameworkFailure(
                            ZLinkFrameworkErrorKind.TYPE_MISMATCH, "Actor type does not match"));
        }
        ZLinkStoreCancellation cancellation =
                () -> ZLinkObjectCreationDeadline.isEnded(terminal, deadline);
        Supplier<CompletionStage<ZLinkActorCreateResult>> retry =
                () ->
                        resumeOrCreate(
                                operation,
                                actorId,
                                actorType,
                                requestPayload,
                                getOrCreate,
                                deadline,
                                excludedTargets,
                                terminal,
                                acceptedCreation);
        return snapshot.hasLiveOwner(locations)
                .thenCompose(
                        live -> {
                            if (cancellation.isCancellationRequested()) {
                                return ZLinkObjectCreationDeadline.ended(terminal, deadline);
                            }
                            if (!live) {
                                return locations
                                        .releaseEndedReservation(
                                                ZLinkAuthorityKeyCodec.actor(actorId),
                                                snapshot.storeVersion(),
                                                cancellation)
                                        .thenCompose(
                                                released -> {
                                                    if (cancellation.isCancellationRequested()) {
                                                        return ZLinkObjectCreationDeadline.ended(
                                                                terminal, deadline);
                                                    }
                                                    return released
                                                            ? retry.get()
                                                            : awaitConflict()
                                                                    .thenCompose(
                                                                            ignored -> retry.get());
                                                });
                            }
                            if (authority.state()
                                    == ZLinkActorAuthorityPayloadCodec.State.CREATING) {
                                return awaitConflict().thenCompose(ignored -> retry.get());
                            }
                            return existing(snapshot, actorId, actorType, getOrCreate, retry);
                        });
    }

    private CompletionStage<ZLinkActorCreateResult> createOnNewTarget(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            ZLinkServiceM6AWireCodec.ApplicationPayload requestPayload,
            boolean getOrCreate,
            long deadline,
            Set<ZLinkPlacementTarget> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        return Creation.beforePlacement(acceptedCreation, terminal, deadline)
                .thenCompose(
                        ignored ->
                                selectTarget(
                                        actorType,
                                        excludedTargets,
                                        terminal,
                                        acceptedCreation == null
                                                ? null
                                                : acceptedCreation.placementRefreshBudget()))
                .thenCompose(
                        target ->
                                sendToTarget(
                                        operation,
                                        actorId,
                                        actorType,
                                        requestPayload,
                                        getOrCreate,
                                        deadline,
                                        target,
                                        excludedTargets,
                                        terminal,
                                        acceptedCreation));
    }

    private CompletionStage<ZLinkActorCreateResult> sendToTarget(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            ZLinkServiceM6AWireCodec.ApplicationPayload requestPayload,
            boolean getOrCreate,
            long deadline,
            ZLinkMeshNodeDescriptor target,
            Set<ZLinkPlacementTarget> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        if (ZLinkObjectCreationDeadline.isEnded(terminal, deadline)) {
            return ZLinkObjectCreationDeadline.ended(terminal, deadline);
        }
        var intent =
                new ZLinkInternalMeshNode.ActorCreateIntent(
                        actorId,
                        actorType,
                        target.rid(),
                        target.lifecycleGeneration(),
                        requestPayload,
                        operation.operationIdHigh(),
                        operation.operationIdLow(),
                        deadline);
        Supplier<CompletionStage<ZLinkActorCreateResult>> excludeAndRetry =
                () ->
                        resumeOrCreate(
                                operation,
                                actorId,
                                actorType,
                                requestPayload,
                                getOrCreate,
                                deadline,
                                excluding(excludedTargets, target),
                                terminal,
                                acceptedCreation);
        Supplier<CompletionStage<ZLinkActorCreateResult>> rereadAndRetry =
                () ->
                        awaitConflict()
                                .thenCompose(
                                        ignored ->
                                                resumeOrCreate(
                                                        operation,
                                                        actorId,
                                                        actorType,
                                                        requestPayload,
                                                        getOrCreate,
                                                        deadline,
                                                        excludedTargets,
                                                        terminal,
                                                        acceptedCreation));
        CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> submitted =
                (acceptedCreation == null
                                ? CompletableFuture.<Void>completedFuture(null)
                                : acceptedCreation.awaitDispatch(
                                        target.rid().equals(node.status().routingId()), deadline))
                        .thenCompose(
                                ignored ->
                                        node.requestAcceptedActorCreate(
                                                target.rid(),
                                                intent,
                                                remainingTimeout(deadline),
                                                terminal,
                                                acceptedCreation));
        return submitted
                .handle(
                        (response, failure) -> {
                            if (failure == null) {
                                return completedResult(
                                        response.terminalEnvelope(),
                                        target.meshName(),
                                        target.rid(),
                                        excludeAndRetry,
                                        rereadAndRetry);
                            }
                            Throwable cause = unwrap(failure);
                            return ZLinkPlacementTarget.refusal(
                                                            ZLinkRequestFailureMapping.causeCode(
                                                                    cause))
                                                    == ZLinkPlacementTarget.Refusal.EXCLUDE_RUN
                                            || (cause
                                                            instanceof
                                                            systems.zlink.contracts.errors
                                                                    .ZlinkSubmitException
                                                    && terminal.wasDefinitelyNotSubmitted())
                                    ? excludeAndRetry.get()
                                    : ZLinkObjectCreationDeadline.afterLostAnswer(
                                            operations,
                                            terminal,
                                            cause,
                                            deadline,
                                            actors.locations.ownerLeaseRenewTimeout(),
                                            cancellation ->
                                                    locations.readCreationTerminal(
                                                            operation, cancellation),
                                            envelope -> {
                                                return completedResult(
                                                        envelope,
                                                        target.meshName(),
                                                        target.rid(),
                                                        excludeAndRetry,
                                                        rereadAndRetry,
                                                        excludedTargets.isEmpty() ? null : cause);
                                            });
                        })
                .thenCompose(result -> result);
    }

    private static Duration remainingTimeout(long deadlineUnixMs) {
        long remainingMillis = deadlineUnixMs - System.currentTimeMillis();
        if (remainingMillis <= 0) {
            return Duration.ofNanos(1);
        }
        return Duration.ofMillis(remainingMillis);
    }

    private CompletionStage<ZLinkActorCreateResult> existing(
            ZLinkAuthoritySnapshot snapshot,
            String actorId,
            String actorType,
            boolean getOrCreate,
            Supplier<CompletionStage<ZLinkActorCreateResult>> observe) {
        var authority = snapshot.requireActor(actorId);
        if (!authority.actorId().equals(actorId) || !authority.stableType().equals(actorType)) {
            return failed("Actor authority identity does not match");
        }
        boolean closing = authority.state() == ZLinkActorAuthorityPayloadCodec.State.CLOSING;
        if (closing && getOrCreate) {
            return awaitConflict().thenCompose(ignored -> observe.get());
        }
        if (!closing
                && (authority.state() != ZLinkActorAuthorityPayloadCodec.State.READY
                        || snapshot.allocation().state() != ZLinkPlacementAllocationState.ACTIVE)) {
            return failed("Actor authority is not Ready");
        }
        if (!getOrCreate) {
            return CompletableFuture.failedFuture(
                    frameworkFailure(
                            ZLinkFrameworkErrorKind.ALREADY_EXISTS, "Actor already exists"));
        }
        return CompletableFuture.completedFuture(
                new ZLinkActorCreateResult.Existing(
                        new ActorRef(
                                actorId,
                                snapshot.objectGeneration(),
                                authority.meshName(),
                                authority.nodeRid())));
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> create(
            ZLinkInternalMeshNode.ActorCreateRequest request) {
        String actorId = request.intent().actorId();
        Creation creation;
        try {
            creation = actors.locations.startCreation();
        } catch (ZLinkFrameworkException closed) {
            return serializeTarget(
                    actorId, () -> executeTarget(request, null, closed, () -> false));
        }
        var created =
                serializeTarget(actorId, () -> executeTarget(request, creation, null, () -> false));
        return creation == null ? created : creation.untilLost(created);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> create(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            Creation creation,
            java.util.function.BooleanSupplier stopRetry) {
        String actorId = request.intent().actorId();
        if (creation == null) return create(request);
        var created =
                serializeTarget(actorId, () -> executeTarget(request, creation, null, stopRetry));
        return creation.untilLost(created);
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> executeTarget(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            Creation creation,
            ZLinkFrameworkException closed,
            java.util.function.BooleanSupplier stopRetry) {
        var intent = request.intent();
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return response(failureEnvelope(request, ZLinkObjectCreationDeadline.exceeded(null)));
        }
        if (closed != null) {
            return response(routeNotConnectedEnvelope());
        }
        return locations
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkCreationTerminalFound found) {
                                return verifiedResponse(found.terminalEnvelope());
                            }
                            if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
                                return response(
                                        failureEnvelope(
                                                request,
                                                ZLinkObjectCreationDeadline.exceeded(null)));
                            }
                            if (activationAdmission.isShuttingDown()) {
                                return response(routeNotConnectedEnvelope());
                            }
                            String ineligible = checkTargetEligible(intent);
                            if (ineligible != null) {
                                return response(routeNotConnectedEnvelope());
                            }
                            return activationAdmission.admit(
                                    "Actor '" + intent.actorId() + "'",
                                    () -> reserveAndCreate(request, operation, creation, stopRetry),
                                    full -> response(routeNotConnectedEnvelope()));
                        });
    }

    private String checkTargetEligible(ZLinkInternalMeshNode.ActorCreateIntent intent) {
        if (!intent.targetNodeRid().equals(node.status().routingId())
                || intent.targetNodeGeneration() != node.status().lifecycleGeneration()) {
            return "Target node lifecycle generation mismatch";
        }
        if (!node.isServing()) {
            return "Target node is not serving";
        }
        if (actors.locations.currentOwnerToken() == null) {
            return "Target owner lease is not active";
        }
        if (node.localEntrySpotId().isEmpty()) {
            return "Target has no Entry Spot identity";
        }
        boolean accepts;
        try {
            accepts = acceptsNewActor.test(intent.stableType());
        } catch (RuntimeException failure) {
            return failure.getMessage() == null ? "Actor type check failed" : failure.getMessage();
        }
        return accepts ? null : "Target has no Entry Spot that accepts this Actor type";
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> reserveAndCreate(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            java.util.function.BooleanSupplier stopRetry) {
        var intent = request.intent();
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return response(failureEnvelope(request, ZLinkObjectCreationDeadline.exceeded(null)));
        }
        ZLinkLocationOwnerToken owner = actors.locations.currentOwnerToken();
        Optional<String> entrySpotId = node.localEntrySpotId();
        if (owner == null || entrySpotId.isEmpty() || !node.isServing()) {
            return response(routeNotConnectedEnvelope());
        }
        long nodeGeneration = node.status().lifecycleGeneration();
        String key = ZLinkAuthorityKeyCodec.actor(intent.actorId());
        byte[] creating =
                authorities.encode(
                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                        intent.stableType(),
                        intent.actorId(),
                        entrySpotId.orElseThrow(),
                        nodeGeneration,
                        1,
                        owner.ownerId(),
                        owner.leaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        nodeGeneration);
        var reserveRequest =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        intent.stableType(),
                        operation,
                        new ZLinkMeshNodeDescriptorKey(meshName, node.status().routingId()),
                        nodeGeneration,
                        owner,
                        creating,
                        ZLinkPlacementCapacityBundle.actor(1));
        return ZLinkTargetReservation.reserve(
                        locations,
                        actors.locations.unconfirmedReservationTracker(),
                        reserveRequest,
                        () -> System.currentTimeMillis() >= intent.deadlineUnixMs(),
                        () ->
                                node.status().lifecycleGeneration() == nodeGeneration
                                        && (creation == null
                                                ? actors.locations.holdsOwnerLease(owner)
                                                : creation.isHeld(owner)),
                        stopRetry)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkObjectOperationCompleted completed) {
                                return verifiedResponse(completed.terminalEnvelope());
                            }
                            if (result instanceof ZLinkPlacementCapacityExhausted) {
                                return response(routeNotConnectedEnvelope());
                            }
                            if (result instanceof ZLinkObjectConflict conflict
                                    && conflict.current() instanceof ZLinkAuthorityMissing) {
                                return response(routeNotConnectedEnvelope());
                            }
                            if (result instanceof ZLinkObjectAlreadyExists
                                    || result instanceof ZLinkObjectConflict) {
                                return response(staleEnvelope("Actor authority already exists"));
                            }
                            if (result instanceof ZLinkObjectTypeMismatch) {
                                return response(
                                        failureEnvelope(
                                                request,
                                                frameworkFailure(
                                                        ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                                                        "Actor type does not match")));
                            }
                            if (!(result instanceof ZLinkObjectReserved reserved)) {
                                return response(
                                        failureEnvelope(
                                                request,
                                                stale(
                                                        "Actor reservation failed: "
                                                                + result.getClass()
                                                                        .getSimpleName())));
                            }
                            var reservation = reserved.reservation();
                            return ZLinkHandlerStages.fromStageSupplier(
                                            () ->
                                                    createReserved(
                                                            request,
                                                            operation,
                                                            creation,
                                                            reservation,
                                                            entrySpotId.orElseThrow(),
                                                            nodeGeneration))
                                    .whenComplete(
                                            (ignored, failure) ->
                                                    actors.locations
                                                            .unconfirmedReservationTracker()
                                                            .releaseUnconfirmedReservation(
                                                                    reservation
                                                                            .reservationVersion()));
                        })
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrap(failure);
                            if (cause
                                    instanceof ZLinkTargetReservation.OutcomeUnconfirmedException) {
                                return CompletableFuture.failedFuture(cause);
                            }
                            return replayAfterConflict(operation, cause);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> createReserved(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            String entrySpotId,
            long nodeGeneration) {
        if (creation != null) {
            creation.reservedAs(reservation);
            try {
                creation.requireHeld(reservation.targetOwner());
            } catch (ZLinkFrameworkException lost) {
                return abortReserved(
                        request,
                        reservation,
                        creation,
                        unavailable("Actor owner lease ended after reserve"));
            }
        }
        if (System.currentTimeMillis() >= request.intent().deadlineUnixMs()) {
            return abortReserved(
                    request, reservation, creation, ZLinkObjectCreationDeadline.exceeded(null));
        }
        if (creation != null) {
            var older =
                    creation.precedingLocalGeneration(
                            reservation, request.intent().deadlineUnixMs());
            if (older != null)
                return older.handle((ignored, failure) -> failure)
                        .thenCompose(
                                failure ->
                                        failure == null
                                                ? awaitRetirementAndCreate(
                                                        request,
                                                        operation,
                                                        creation,
                                                        reservation,
                                                        entrySpotId,
                                                        nodeGeneration)
                                                : abortReserved(
                                                        request,
                                                        reservation,
                                                        creation,
                                                        unwrap(failure)));
        }
        return awaitRetirementAndCreate(
                request, operation, creation, reservation, entrySpotId, nodeGeneration);
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> awaitRetirementAndCreate(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            String entrySpotId,
            long entrySpotGeneration) {
        var intent = request.intent();
        return ZLinkObjectCreationDeadline.runWithinDeadline(
                        intent.deadlineUnixMs(),
                        () -> {
                            CompletionStage<Void> admitted =
                                    creation == null
                                            ? CompletableFuture.completedFuture(null)
                                            : creation.awaitOpen(intent.deadlineUnixMs());
                            return admitted.thenCompose(
                                    ignored ->
                                            actors.awaitReservedActorRetirement(
                                                    meshName,
                                                    intent.actorId(),
                                                    reservation.objectGeneration()));
                        })
                .handle((ignored, failure) -> failure)
                .thenCompose(
                        failure -> {
                            if (creation != null) {
                                try {
                                    creation.requireHeld(reservation.targetOwner());
                                } catch (ZLinkFrameworkException lost) {
                                    return abortReserved(
                                            request,
                                            reservation,
                                            creation,
                                            unavailable("Actor owner lease ended after reserve"));
                                }
                            }
                            if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
                                return abortReserved(
                                        request,
                                        reservation,
                                        creation,
                                        ZLinkObjectCreationDeadline.exceeded(null));
                            }
                            if (failure != null) {
                                return abortReserved(request, reservation, creation, failure);
                            }
                            return createFromPayload(
                                    request,
                                    operation,
                                    creation,
                                    reservation,
                                    entrySpotId,
                                    entrySpotGeneration);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> createFromPayload(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            String entrySpotId,
            long entrySpotGeneration) {
        var intent = request.intent();
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return abortReserved(
                    request, reservation, creation, ZLinkObjectCreationDeadline.exceeded(null));
        }
        ZLinkMessage createRequest;
        try {
            var application = intent.payload();
            createRequest =
                    ZLinkReceivedPayload.fromEncoded(
                            ZLinkEncodedPayload.from(application.payload()),
                            ZLinkCodecRegistration.serializerForReceivedContentType(
                                    serializer, application.contentType()),
                            application.contentType());
        } catch (RuntimeException invalid) {
            // §7: pre-callback failure cancels the reservation without storing Failed.
            return abortReserved(request, reservation, creation, invalid);
        }
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actors.createReservedActor(
                                        meshName,
                                        intent.actorId(),
                                        intent.stableType(),
                                        createRequest,
                                        reservation.objectGeneration(),
                                        reservation.authorityOwnerGeneration(),
                                        intent.deadlineUnixMs(),
                                        creation))
                .thenCompose(
                        result -> {
                            // §5.1: a result under an ended lease is neither recorded nor used.
                            if (creation != null) {
                                try {
                                    creation.requireHeld(reservation.targetOwner());
                                } catch (ZLinkFrameworkException lost) {
                                    return abortReserved(
                                            request,
                                            reservation,
                                            creation,
                                            unavailable("Actor owner lease ended after reserve"));
                                }
                            }
                            return completeTarget(
                                    request,
                                    operation,
                                    creation,
                                    reservation,
                                    entrySpotId,
                                    entrySpotGeneration,
                                    result);
                        })
                .exceptionallyCompose(
                        failure -> {
                            var cause = unwrap(failure);
                            if (cause
                                    instanceof ZLinkTargetReservation.OutcomeUnconfirmedException) {
                                return CompletableFuture.failedFuture(cause);
                            }
                            if (cause
                                    instanceof ZLinkObjectCreationDeadline.ApplicationFailure app) {
                                return failReserved(
                                        request,
                                        operation,
                                        creation,
                                        reservation,
                                        actorCreateFailed(app.getCause()));
                            }
                            return abortReserved(request, reservation, creation, cause);
                        });
    }

    private static Throwable actorCreateFailed(Throwable failure) {
        return ZLinkRequestFailureMapping.receivedFailure(
                ZLinkFrameworkErrorKind.INTERNAL_FAILURE,
                "Actor creation failed",
                FRAMEWORK_ERROR_CODE_ACTOR_CREATE_FAILED_VALUE,
                Map.of(),
                failure);
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> completeTarget(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            String entrySpotId,
            long entrySpotGeneration,
            ZLinkActorCreateResult result) {
        if (result instanceof ZLinkActorCreateResult.Rejected rejected) {
            ActorRef rejectedRef =
                    new ActorRef(
                            request.intent().actorId(),
                            reservation.objectGeneration(),
                            meshName,
                            node.status().routingId());
            ZLinkCreationOperationTerminal terminal =
                    resultTerminal(
                            operation,
                            reservation,
                            ZLinkCreationTerminalState.REJECTED,
                            new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED,
                                    rejectedRef),
                            rejected.reply(),
                            request.intent().deadlineUnixMs());
            byte[] envelope = terminal.terminalEnvelope();
            if (creation != null && !creation.enterFinalWrite()) {
                return abortReserved(
                        request,
                        reservation,
                        creation,
                        unavailable("Actor owner lease ended before rejection"));
            }
            return ZLinkTargetReservation.settle(
                            locations,
                            reservation,
                            operation,
                            () -> ownsLive(reservation, creation),
                            creation == null ? null : creation.lostSignal(),
                            current ->
                                    locations.reject(
                                            current,
                                            terminalFor(terminal, current),
                                            () -> !ownsLive(current, creation)),
                            status ->
                                    status == ZLinkObjectRejectResult.REJECTED
                                            || status == ZLinkObjectRejectResult.ALREADY_REJECTED)
                    .thenCompose(
                            settled ->
                                    switch (settled.outcome()) {
                                        case APPLIED -> {
                                            finishReservation(reservation);
                                            yield response(envelope);
                                        }
                                        case TERMINAL_FOUND -> {
                                            finishReservation(reservation);
                                            yield verifiedResponse(settled.terminalEnvelope());
                                        }
                                        case RESERVATION_ENDED ->
                                                response(
                                                        staleEnvelope(
                                                                "Actor rejection lost its"
                                                                        + " reservation"));
                                        case LEASE_ENDED -> outcomeUnconfirmed(creation);
                                    });
        }
        ActorRef actor =
                result instanceof ZLinkActorCreateResult.Created created
                        ? created.actor()
                        : ((ZLinkActorCreateResult.Existing) result).actor();
        ZLinkMessage reply =
                result instanceof ZLinkActorCreateResult.Created created ? created.reply() : null;
        ActorRef published =
                new ActorRef(
                        request.intent().actorId(),
                        reservation.objectGeneration(),
                        meshName,
                        node.status().routingId());
        ZLinkCreationOperationTerminal terminal =
                resultTerminal(
                        operation,
                        reservation,
                        ZLinkCreationTerminalState.CREATED,
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED, published),
                        reply,
                        request.intent().deadlineUnixMs());
        byte[] envelope = terminal.terminalEnvelope();
        byte[] ready =
                authorities.encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        request.intent().stableType(),
                        request.intent().actorId(),
                        entrySpotId,
                        entrySpotGeneration,
                        1,
                        reservation.targetOwner().ownerId(),
                        reservation.targetOwner().leaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        node.status().lifecycleGeneration());
        if (creation != null && !creation.enterFinalWrite()) {
            return abortReserved(
                    request,
                    reservation,
                    creation,
                    unavailable("Actor owner lease ended before Ready commit"));
        }
        if (System.currentTimeMillis() >= request.intent().deadlineUnixMs()) {
            return actors.discardReservedActor(
                            meshName, actor.actorId(), reservation.objectGeneration())
                    .handle((ignored, cleanupFailure) -> (Void) null)
                    .thenCompose(
                            ignored ->
                                    abortReserved(
                                            request,
                                            reservation,
                                            creation,
                                            ZLinkObjectCreationDeadline.exceeded(null)));
        }
        return ZLinkTargetReservation.settle(
                        locations,
                        reservation,
                        operation,
                        () -> ownsLive(reservation, creation),
                        creation == null ? null : creation.lostSignal(),
                        current ->
                                locations.commit(
                                        current,
                                        ready,
                                        terminalFor(terminal, current),
                                        () ->
                                                !ownsLive(current, creation)
                                                        || (creation != null
                                                                && creation
                                                                        .isHostShutdownStopReached())),
                        status ->
                                status == ZLinkObjectCommitResult.COMMITTED
                                        || status == ZLinkObjectCommitResult.ALREADY_COMMITTED)
                .thenCompose(
                        settled -> {
                            if (settled.outcome() == ZLinkTargetReservation.SettleOutcome.APPLIED
                                    || (settled.outcome()
                                                    == ZLinkTargetReservation.SettleOutcome
                                                            .TERMINAL_FOUND
                                            && java.util.Arrays.equals(
                                                    settled.terminalEnvelope(), envelope))) {
                                finishReservation(reservation);
                                var readySnapshot =
                                        new ZLinkAuthorityStored(
                                                        reservation.storeVersion(),
                                                        ready,
                                                        reservation.objectGeneration(),
                                                        reservation.authorityOwnerGeneration(),
                                                        reservation.targetOwner().ownerId(),
                                                        reservation.targetOwner().leaseGeneration(),
                                                        new ZLinkPlacementAllocation(
                                                                ZLinkPlacementAllocationState
                                                                        .ACTIVE,
                                                                ZLinkPlacementObjectKind.ACTOR,
                                                                request.intent().stableType(),
                                                                reservation.targetDescriptor(),
                                                                reservation
                                                                        .targetDescriptorLifecycleGeneration(),
                                                                ZLinkPlacementCapacityBundle.actor(
                                                                        1)),
                                                        Instant.now())
                                                .snapshot(reservation.authorityKey());
                                return actors.locations
                                        .setActorRef(
                                                request.intent().stableType(),
                                                actor.actorId(),
                                                published)
                                        .thenCompose(
                                                ignored ->
                                                        actors.confirmReady(
                                                                        actor.actorId(),
                                                                        readySnapshot)
                                                                .whenComplete(
                                                                        (ok, failure) -> {
                                                                            if (failure != null) {
                                                                                actors.locations
                                                                                        .abandonActor(
                                                                                                actor
                                                                                                        .actorId());
                                                                            }
                                                                        }))
                                        .thenCompose(ignored -> response(envelope));
                            }
                            if (settled.outcome()
                                    == ZLinkTargetReservation.SettleOutcome.TERMINAL_FOUND) {
                                finishReservation(reservation);
                                return actors.discardReservedActor(
                                                meshName,
                                                actor.actorId(),
                                                reservation.objectGeneration())
                                        .thenCompose(
                                                ignored ->
                                                        verifiedResponse(
                                                                settled.terminalEnvelope()));
                            }
                            if (settled.outcome()
                                    == ZLinkTargetReservation.SettleOutcome.LEASE_ENDED) {
                                return outcomeUnconfirmed(creation);
                            }
                            return actors.discardReservedActor(
                                            meshName,
                                            actor.actorId(),
                                            reservation.objectGeneration())
                                    .thenCompose(
                                            ignored ->
                                                    response(
                                                            staleEnvelope(
                                                                    "Actor Ready commit lost its"
                                                                            + " reservation")));
                        })
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrap(failure);
                            if (creation != null
                                    && !(cause
                                            instanceof
                                            ZLinkTargetReservation.OutcomeUnconfirmedException)) {
                                creation.abandonUnconfirmedReady();
                            }
                            return actors.discardReservedActor(
                                            meshName,
                                            actor.actorId(),
                                            reservation.objectGeneration())
                                    .handle((ignored, cleanupFailure) -> (Void) null)
                                    .thenCompose(ignored -> CompletableFuture.failedFuture(cause));
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> abortReserved(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkObjectReservation reservation,
            Creation creation,
            Throwable failure) {
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actors.discardReservedActor(
                                        meshName,
                                        request.intent().actorId(),
                                        reservation.objectGeneration()))
                .handle(
                        (ignored, cleanupFailure) -> {
                            var cause = unwrap(failure);
                            if (cleanupFailure != null && cause != unwrap(cleanupFailure)) {
                                cause.addSuppressed(unwrap(cleanupFailure));
                            }
                            return cause;
                        })
                .thenCompose(
                        cause ->
                                (ownsLive(reservation, creation)
                                                ? ZLinkTargetReservation.settle(
                                                        locations,
                                                        reservation,
                                                        null,
                                                        () -> ownsLive(reservation, creation),
                                                        creation == null
                                                                ? null
                                                                : creation.lostSignal(),
                                                        current ->
                                                                locations.abort(
                                                                        current,
                                                                        () ->
                                                                                !ownsLive(
                                                                                        current,
                                                                                        creation)),
                                                        status ->
                                                                status
                                                                        != ZLinkObjectAbortResult
                                                                                .STALE)
                                                : locations
                                                        .abort(reservation, OPEN)
                                                        .thenApply(
                                                                result ->
                                                                        result
                                                                                        != ZLinkObjectAbortResult
                                                                                                .STALE
                                                                                ? ZLinkTargetReservation
                                                                                        .SettleResult
                                                                                        .APPLIED
                                                                                : ZLinkTargetReservation
                                                                                        .SettleResult
                                                                                        .RESERVATION_ENDED))
                                        .thenCompose(
                                                settled -> {
                                                    if (settled.outcome()
                                                            == ZLinkTargetReservation.SettleOutcome
                                                                    .APPLIED) {
                                                        finishReservation(reservation);
                                                    }
                                                    int[] result =
                                                            node.actorCreateFailure(
                                                                    request.intent().actorId(),
                                                                    request.sourceNodeRid(),
                                                                    cause);
                                                    return response(
                                                            terminalEnvelope(
                                                                    null, null, result[0],
                                                                    result[1]));
                                                }));
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> failReserved(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkObjectReservation reservation,
            Throwable failure) {
        if (creation != null && !creation.enterFinalWrite()) {
            return abortReserved(
                    request,
                    reservation,
                    creation,
                    unavailable("Actor owner lease ended before failure write"));
        }
        int[] result =
                node.actorCreateFailure(
                        request.intent().actorId(), request.sourceNodeRid(), failure);
        byte[] envelope = terminalEnvelope(null, null, result[0], result[1]);
        ZLinkCreationOperationTerminal terminal =
                terminal(
                        operation,
                        reservation,
                        ZLinkCreationTerminalState.FAILED,
                        envelope,
                        request.intent().deadlineUnixMs());
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actors.discardReservedActor(
                                        meshName,
                                        request.intent().actorId(),
                                        reservation.objectGeneration()))
                // The failure is recorded even if the Actor's own cleanup fails (§7).
                .handle((ignored, cleanupFailure) -> (Void) null)
                .thenCompose(
                        ignored ->
                                ZLinkTargetReservation.settle(
                                        locations,
                                        reservation,
                                        operation,
                                        () -> ownsLive(reservation, creation),
                                        creation == null ? null : creation.lostSignal(),
                                        current ->
                                                locations.abort(
                                                        current,
                                                        terminalFor(terminal, current),
                                                        () -> !ownsLive(current, creation)),
                                        status ->
                                                status == ZLinkObjectAbortResult.ABORTED
                                                        || status
                                                                == ZLinkObjectAbortResult
                                                                        .ALREADY_ABORTED))
                .thenCompose(
                        settled ->
                                switch (settled.outcome()) {
                                    case APPLIED -> {
                                        finishReservation(reservation);
                                        yield response(envelope);
                                    }
                                    case TERMINAL_FOUND -> {
                                        finishReservation(reservation);
                                        yield verifiedResponse(settled.terminalEnvelope());
                                    }
                                    case RESERVATION_ENDED ->
                                            response(
                                                    staleEnvelope(
                                                            "Actor failure lost its reservation"));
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
        actors.locations
                .unconfirmedReservationTracker()
                .finishReservation(reservation.reservationVersion());
    }

    private boolean ownsLive(ZLinkObjectReservation reservation, Creation creation) {
        if (node.status().lifecycleGeneration()
                != reservation.targetDescriptorLifecycleGeneration()) {
            return false;
        }
        return creation == null
                ? actors.locations.holdsOwnerLease(reservation.targetOwner())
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

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> replayAfterConflict(
            ZLinkCreationOperationIdentity operation, Throwable failure) {
        return locations
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        read ->
                                read instanceof ZLinkCreationTerminalFound found
                                        ? verifiedResponse(found.terminalEnvelope())
                                        : CompletableFuture.failedFuture(failure));
    }

    private byte[] routeNotConnectedEnvelope() {
        int[] pair =
                ZLinkRequestFailureMapping.outgoing(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE);
        return terminalEnvelope(null, null, pair[0], pair[1]);
    }

    private byte[] staleEnvelope(String message) {
        int[] pair =
                ZLinkRequestFailureMapping.outgoing(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE);
        return terminalEnvelope(null, null, pair[0], pair[1]);
    }

    private byte[] failureEnvelope(
            ZLinkInternalMeshNode.ActorCreateRequest request, Throwable failure) {
        int[] pair =
                node.actorCreateFailure(
                        request.intent().actorId(), request.sourceNodeRid(), failure);
        return terminalEnvelope(null, null, pair[0], pair[1]);
    }

    private byte[] terminalEnvelope(
            ZLinkServiceM6BWireCodec.ActorCreateTerminal creation,
            ZLinkMessage reply,
            int terminalResult,
            int failureCode) {
        var application =
                reply == null ? null : encodeApplicationPayload("zlink.actor-create-reply", reply);
        return wire.encodeCreationOperationTerminal(
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        terminalResult, failureCode, creation, application));
    }

    /** A result that cannot be stored is a failed creation, as if the callback had thrown (§7). */
    private ZLinkCreationOperationTerminal resultTerminal(
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            ZLinkCreationTerminalState state,
            ZLinkServiceM6BWireCodec.ActorCreateTerminal creation,
            ZLinkMessage reply,
            long deadlineUnixMs) {
        try {
            return terminal(
                    operation,
                    reservation,
                    state,
                    terminalEnvelope(creation, reply, 0, FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE),
                    deadlineUnixMs);
        } catch (RuntimeException failure) {
            throw new ZLinkObjectCreationDeadline.ApplicationFailure(failure);
        }
    }

    private ZLinkCreationOperationTerminal terminal(
            ZLinkCreationOperationIdentity operation,
            ZLinkObjectReservation reservation,
            ZLinkCreationTerminalState state,
            byte[] envelope,
            long deadlineUnixMs) {
        return new ZLinkCreationOperationTerminal(
                operation,
                reservation,
                state,
                envelope,
                Instant.ofEpochMilli(
                        Math.addExact(
                                deadlineUnixMs,
                                ZLinkServiceRuntimeRules.CREATION_TERMINAL_RETENTION.toMillis())));
    }

    private CompletionStage<ZLinkActorCreateResult> completedResult(
            byte[] envelope, String targetMeshName, RoutingId targetNodeRid) {
        return completedResult(envelope, targetMeshName, targetNodeRid, null, null);
    }

    private CompletionStage<ZLinkActorCreateResult> completedResult(
            byte[] envelope,
            String targetMeshName,
            RoutingId targetNodeRid,
            Supplier<CompletionStage<ZLinkActorCreateResult>> excludeAndRetry,
            Supplier<CompletionStage<ZLinkActorCreateResult>> rereadAndRetry) {
        return completedResult(
                envelope, targetMeshName, targetNodeRid, excludeAndRetry, rereadAndRetry, null);
    }

    private CompletionStage<ZLinkActorCreateResult> completedResult(
            byte[] envelope,
            String targetMeshName,
            RoutingId targetNodeRid,
            Supplier<CompletionStage<ZLinkActorCreateResult>> excludeAndRetry,
            Supplier<CompletionStage<ZLinkActorCreateResult>> rereadAndRetry,
            Throwable repeatedRouteNotConnectedFailure) {
        try {
            var terminal =
                    wire.decodeCreationOperationTerminal(envelope, targetMeshName, targetNodeRid);
            if (excludeAndRetry != null
                    && ZLinkPlacementTarget.refusal(terminal.failureCode())
                            == ZLinkPlacementTarget.Refusal.EXCLUDE_RUN) {
                if (repeatedRouteNotConnectedFailure != null) {
                    return CompletableFuture.failedFuture(repeatedRouteNotConnectedFailure);
                }
                return excludeAndRetry.get();
            }
            if (rereadAndRetry != null
                    && ZLinkPlacementTarget.refusal(terminal.failureCode())
                            == ZLinkPlacementTarget.Refusal.READ_AUTHORITY) {
                return rereadAndRetry.get();
            }
            if (terminal.terminalResult() != RequestResult.OK.value()
                    || terminal.creation() == null) {
                //  Classify the create terminal + fine failure code via the
                //  shared translator instead of collapsing to InternalFailure
                //  (spec 32:81-118).
                ZLinkBackendRequestResult result =
                        ZLinkBackendRequestResult.fromWireTerminal(terminal.terminalResult());
                ZLinkFrameworkErrorKind kind = result.toFrameworkErrorKind(terminal.failureCode());
                return CompletableFuture.failedFuture(
                        ZLinkRequestFailureMapping.receivedFailure(
                                kind,
                                "Actor create failed with terminal result "
                                        + result
                                        + " and failure code "
                                        + ZLinkRequestFailureMapping.failureName(
                                                terminal.failureCode()),
                                terminal.failureCode(),
                                Map.of()));
            }
            var application = terminal.applicationPayload();
            ZLinkMessage reply =
                    application == null
                            ? null
                            : ZLinkReceivedPayload.fromEncoded(
                                    ZLinkEncodedPayload.from(application.payload()),
                                    ZLinkCodecRegistration.serializerForReceivedContentType(
                                            serializer, application.contentType()),
                                    application.contentType());
            return CompletableFuture.completedFuture(
                    switch (terminal.creation().result()) {
                        case EXISTING ->
                                new ZLinkActorCreateResult.Existing(terminal.creation().actor());
                        case CREATED ->
                                new ZLinkActorCreateResult.Created(
                                        terminal.creation().actor(), reply);
                        case REJECTED -> new ZLinkActorCreateResult.Rejected(reply);
                    });
        } catch (ZLinkFrameworkException framework) {
            return CompletableFuture.failedFuture(framework);
        } catch (IllegalArgumentException decode) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor create reply could not be decoded.",
                            decode));
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<ZLinkMeshNodeDescriptor> selectTarget(
            String actorType,
            Set<ZLinkPlacementTarget> excludedTargets,
            CompletableFuture<?> terminal) {
        return selectTarget(actorType, excludedTargets, terminal, null);
    }

    CompletionStage<ZLinkMeshNodeDescriptor> selectTarget(
            String actorType,
            Set<ZLinkPlacementTarget> excludedTargets,
            CompletableFuture<?> terminal,
            java.util.concurrent.atomic.AtomicBoolean refreshBudget) {
        return locationResolvers.selectPlacement(
                meshName,
                ZLinkPlacementObjectKind.ACTOR,
                actorType,
                node,
                excludedTargets,
                terminal,
                false,
                refreshBudget);
    }

    public CompletionStage<ZLinkActorRuntime.EntrySpotTarget> selectEntrySpotTarget(
            String actorType, Duration timeout) {
        if (actorType == null || actorType.isBlank()) {
            return failed("Actor stable type is not available");
        }
        if (timeout == null || timeout.isZero() || timeout.isNegative()) {
            return failed("Entry Spot selection timeout must be positive");
        }
        var caller =
                ZLinkServiceOperationRegistry.<ZLinkActorRuntime.EntrySpotTarget>prepareOperation(
                        ZLinkServiceOperationIds.next());
        return operations.submit(
                caller,
                timeout,
                () ->
                        selectTarget(actorType, Set.of(), caller.completion())
                                .thenApply(
                                        target -> {
                                            var entry =
                                                    resolveEntrySpot(
                                                            target,
                                                            ZLinkFrameworkErrorKind
                                                                    .INTERNAL_FAILURE);
                                            return new ZLinkActorRuntime.EntrySpotTarget(
                                                    new SpotTransportAddress(
                                                            target.meshName(),
                                                            target.rid(),
                                                            entry.spotId(),
                                                            entry.spotGeneration(),
                                                            target.lifecycleGeneration(),
                                                            target.lifecycleGeneration(),
                                                            target.leaseGeneration(),
                                                            ZLinkSpotKind.ENTRY));
                                        }),
                ignored -> {});
    }

    private static Set<ZLinkPlacementTarget> excluding(
            Set<ZLinkPlacementTarget> current, ZLinkMeshNodeDescriptor descriptor) {
        var result = new HashSet<>(current);
        result.add(ZLinkPlacementTarget.of(descriptor));
        return Set.copyOf(result);
    }

    private static EntrySpot resolveEntrySpot(
            ZLinkMeshNodeDescriptor target, ZLinkFrameworkErrorKind missingIdentityKind) {
        var spotId =
                target.entrySpotId()
                        .orElseThrow(
                                () ->
                                        frameworkFailure(
                                                missingIdentityKind,
                                                "Target descriptor has no Entry Spot identity"));
        return new EntrySpot(spotId, target.lifecycleGeneration());
    }

    private record EntrySpot(String spotId, long spotGeneration) {}

    private ZLinkServiceM6AWireCodec.ApplicationPayload encodeApplicationPayload(
            String packetName, ZLinkMessage message) {
        var encoded = ZLinkPayloadEncoding.encode(serializer, message);
        try (var payload = encoded.payload()) {
            ByteBuffer buffer = ZLinkFrameworkMultipartView.buffer(payload, 0);
            byte[] bytes = new byte[buffer.remaining()];
            buffer.get(bytes);
            return new ZLinkServiceM6AWireCodec.ApplicationPayload(
                    packetName, encoded.contentType(), bytes);
        }
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> response(byte[] envelope) {
        return CompletableFuture.completedFuture(
                new ZLinkInternalMeshNode.ActorCreateResponse(envelope));
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> verifiedResponse(
            byte[] envelope) {
        try {
            wire.decodeCreationOperationTerminal(envelope, meshName, node.status().routingId());
            return response(envelope);
        } catch (ZLinkFrameworkException failure) {
            return CompletableFuture.failedFuture(failure);
        } catch (IllegalArgumentException invalid) {
            return CompletableFuture.failedFuture(
                    new ZLinkFrameworkException(
                            ZLinkFrameworkErrorKind.PROTOCOL_ERROR,
                            "Actor creation terminal failed integrity validation",
                            invalid));
        }
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> serializeTarget(
            String actorId,
            Supplier<CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse>> operation) {
        CompletableFuture<Void> next = new CompletableFuture<>();
        CompletableFuture<Void> previous = targetTails.put(actorId, next);
        CompletionStage<Void> ready =
                previous == null
                        ? CompletableFuture.completedFuture(null)
                        : previous.handle((ignored, failure) -> null);
        CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> result =
                ready.thenCompose(ignored -> operation.get());
        result.whenComplete(
                (ignored, failure) -> {
                    next.complete(null);
                    targetTails.remove(actorId, next);
                });
        return result;
    }

    static CompletionStage<Void> awaitConflict() {
        return CompletableFuture.supplyAsync(
                () -> null,
                ZLinkExecutionSubmission.delayedExecutor(
                        CONFLICT_RETRY_DELAY_MILLIS, TimeUnit.MILLISECONDS));
    }

    private static ZLinkFrameworkException unavailable(String message) {
        return ZLinkRequestFailureMapping.receivedFailure(
                ZLinkFrameworkErrorKind.UNAVAILABLE,
                message,
                FRAMEWORK_ERROR_CODE_ACTOR_LOCATION_STALE_VALUE,
                Map.of());
    }

    private static ZLinkFrameworkException stale(String message) {
        return frameworkFailure(ZLinkFrameworkErrorKind.INTERNAL_FAILURE, message);
    }

    private static ZLinkFrameworkException frameworkFailure(
            ZLinkFrameworkErrorKind kind, String message) {
        return new ZLinkFrameworkException(kind, message);
    }

    private static <T> CompletionStage<T> failed(String message) {
        return CompletableFuture.failedFuture(stale(message));
    }

    private static Throwable unwrap(Throwable failure) {
        Throwable current = failure;
        while ((current instanceof CompletionException || current instanceof ExecutionException)
                && current.getCause() != null) {
            current = current.getCause();
        }
        return current;
    }
}
