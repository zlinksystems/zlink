package systems.zlink.framework.runtime.actors;

import static systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration.LEGACY_JSON_CONTENT_TYPE;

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
import systems.zlink.framework.locations.*;
import systems.zlink.framework.messaging.ZLinkMessage;
import systems.zlink.framework.runtime.binding.ZLinkJavaDurableRequest;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.locations.*;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkObjectCreationDeadline;
import systems.zlink.framework.runtime.internal.messaging.ZLinkEncodedPayloadAccess;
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
import systems.zlink.framework.spots.ZLinkSpotKind;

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
        byte[] requestEnvelope = encodeCreateRequest(createRequest);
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
                                        requestEnvelope,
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
            byte[] requestEnvelope,
            boolean getOrCreate,
            long deadline,
            Set<ZLinkMeshNodeDescriptorKey> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        return actors.locations
                .settleEndedCreation(actorId)
                .thenCompose(ignored -> locations.readCreationTerminal(operation, OPEN))
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkCreationTerminalFound found) {
                                return completedResult(found.terminalEnvelope(), actorId);
                            }
                            if (System.currentTimeMillis() >= deadline) {
                                return CompletableFuture.failedFuture(
                                        ZLinkObjectCreationDeadline.exceeded(null));
                            }
                            if (!getOrCreate) {
                                return createOnNewTarget(
                                        operation,
                                        actorId,
                                        actorType,
                                        requestEnvelope,
                                        false,
                                        deadline,
                                        excludedTargets,
                                        terminal,
                                        acceptedCreation);
                            }
                            return locations
                                    .read(ZLinkAuthorityKeyCodec.actor(actorId), OPEN)
                                    .thenCompose(
                                            current -> {
                                                if (current
                                                        instanceof
                                                        ZLinkAuthoritySnapshot snapshot) {
                                                    var authority = snapshot.requireActor(actorId);
                                                    if (authority.actorId().equals(actorId)
                                                            && authority
                                                                    .stableType()
                                                                    .equals(actorType)
                                                            && authority.state()
                                                                    != ZLinkActorAuthorityPayloadCodec
                                                                            .State.CREATING) {
                                                        return snapshot.hasLiveOwner(locations)
                                                                .thenCompose(
                                                                        live ->
                                                                                live
                                                                                        ? existing(
                                                                                                snapshot,
                                                                                                actorId,
                                                                                                actorType,
                                                                                                true,
                                                                                                () ->
                                                                                                        resumeOrCreate(
                                                                                                                operation,
                                                                                                                actorId,
                                                                                                                actorType,
                                                                                                                requestEnvelope,
                                                                                                                true,
                                                                                                                deadline,
                                                                                                                excludedTargets,
                                                                                                                terminal,
                                                                                                                acceptedCreation))
                                                                                        : createOnNewTarget(
                                                                                                operation,
                                                                                                actorId,
                                                                                                actorType,
                                                                                                requestEnvelope,
                                                                                                true,
                                                                                                deadline,
                                                                                                excludedTargets,
                                                                                                terminal,
                                                                                                acceptedCreation));
                                                    }
                                                }
                                                return createOnNewTarget(
                                                        operation,
                                                        actorId,
                                                        actorType,
                                                        requestEnvelope,
                                                        true,
                                                        deadline,
                                                        excludedTargets,
                                                        terminal,
                                                        acceptedCreation);
                                            });
                        });
    }

    private CompletionStage<ZLinkActorCreateResult> createOnNewTarget(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            byte[] requestEnvelope,
            boolean getOrCreate,
            long deadline,
            Set<ZLinkMeshNodeDescriptorKey> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        return selectTarget(actorType, excludedTargets, terminal)
                .thenCompose(
                        target ->
                                reserveAndSubmit(
                                        operation,
                                        actorId,
                                        actorType,
                                        requestEnvelope,
                                        getOrCreate,
                                        deadline,
                                        target,
                                        resolveEntrySpot(
                                                target, ZLinkFrameworkErrorKind.UNAVAILABLE),
                                        excludedTargets,
                                        terminal,
                                        acceptedCreation));
    }

    private CompletionStage<ZLinkActorCreateResult> reserveAndSubmit(
            ZLinkCreationOperationIdentity operation,
            String actorId,
            String actorType,
            byte[] requestEnvelope,
            boolean getOrCreate,
            long deadline,
            ZLinkMeshNodeDescriptor target,
            EntrySpot entry,
            Set<ZLinkMeshNodeDescriptorKey> excludedTargets,
            ZLinkServiceOperationRegistry.Operation<?> terminal,
            Creation acceptedCreation) {
        String key = ZLinkAuthorityKeyCodec.actor(actorId);
        byte[] creating =
                authorities.encode(
                        ZLinkActorAuthorityPayloadCodec.State.CREATING,
                        actorType,
                        actorId,
                        entry.spotId(),
                        entry.spotGeneration(),
                        1,
                        target.ownerId(),
                        target.leaseGeneration(),
                        target.meshName(),
                        target.rid(),
                        target.lifecycleGeneration());
        var request =
                new ZLinkObjectReservationRequest(
                        ZLinkPlacementObjectKind.ACTOR,
                        key,
                        actorType,
                        requestEnvelope,
                        new ZLinkMeshNodeDescriptorKey(target.meshName(), target.rid()),
                        target.lifecycleGeneration(),
                        new ZLinkLocationOwnerToken(target.ownerId(), target.leaseGeneration()),
                        creating,
                        ZLinkPlacementCapacityBundle.actor(1));
        return locations
                .reserve(request, () -> System.currentTimeMillis() >= deadline)
                .thenCompose(
                        result -> {
                            if (result instanceof ZLinkObjectAlreadyExists exists) {
                                return existing(
                                        exists.current(),
                                        actorId,
                                        actorType,
                                        getOrCreate,
                                        () ->
                                                resumeOrCreate(
                                                        operation,
                                                        actorId,
                                                        actorType,
                                                        requestEnvelope,
                                                        getOrCreate,
                                                        deadline,
                                                        excludedTargets,
                                                        terminal,
                                                        acceptedCreation));
                            }
                            if (result instanceof ZLinkObjectTypeMismatch) {
                                return CompletableFuture.failedFuture(
                                        frameworkFailure(
                                                ZLinkFrameworkErrorKind.TYPE_MISMATCH,
                                                "Actor type does not match"));
                            }
                            if (result instanceof ZLinkObjectConflict conflict) {
                                Set<ZLinkMeshNodeDescriptorKey> retryTargets =
                                        conflict.current() instanceof ZLinkAuthorityMissing
                                                ? excluding(excludedTargets, target)
                                                : excludedTargets;
                                return awaitConflict()
                                        .thenCompose(
                                                ignored ->
                                                        resumeOrCreate(
                                                                operation,
                                                                actorId,
                                                                actorType,
                                                                requestEnvelope,
                                                                getOrCreate,
                                                                deadline,
                                                                retryTargets,
                                                                terminal,
                                                                acceptedCreation));
                            }
                            if (result instanceof ZLinkPlacementCapacityExhausted) {
                                return resumeOrCreate(
                                        operation,
                                        actorId,
                                        actorType,
                                        requestEnvelope,
                                        getOrCreate,
                                        deadline,
                                        excluding(excludedTargets, target),
                                        terminal,
                                        acceptedCreation);
                            }
                            if (!(result instanceof ZLinkObjectReserved reserved)) {
                                return failed(
                                        "Actor reservation failed: "
                                                + result.getClass().getSimpleName());
                            }
                            ZLinkObjectReservation reservation = reserved.reservation();
                            if (terminal.isDone()) {
                                return locations
                                        .abort(reservation, OPEN)
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.failedFuture(
                                                                ZLinkObjectCreationDeadline
                                                                        .exceeded(null)));
                            }
                            var fence = reservationFence(reservation);
                            var intent =
                                    new ZLinkInternalMeshNode.ActorCreateIntent(
                                            actorId,
                                            actorType,
                                            fence,
                                            operation.operationIdHigh(),
                                            operation.operationIdLow(),
                                            deadline);
                            return awaitAcceptedReservation(
                                            acceptedCreation, target, reservation, deadline)
                                    .thenCompose(
                                            ignored -> {
                                                CompletionStage<
                                                                ZLinkInternalMeshNode
                                                                        .ActorCreateResponse>
                                                        submittedRequest =
                                                                node.requestAcceptedActorCreate(
                                                                        target.rid(),
                                                                        intent,
                                                                        remainingTimeout(deadline),
                                                                        terminal,
                                                                        acceptedCreation);
                                                return submittedRequest
                                                        .thenCompose(
                                                                response ->
                                                                        completedOrExcluded(
                                                                                response
                                                                                        .terminalEnvelope(),
                                                                                target,
                                                                                () ->
                                                                                        resumeOrCreate(
                                                                                                newOperation(),
                                                                                                actorId,
                                                                                                actorType,
                                                                                                requestEnvelope,
                                                                                                getOrCreate,
                                                                                                deadline,
                                                                                                excluding(
                                                                                                        excludedTargets,
                                                                                                        target),
                                                                                                terminal,
                                                                                                acceptedCreation)))
                                                        .exceptionallyCompose(
                                                                failure -> {
                                                                    Throwable cause =
                                                                            unwrap(failure);
                                                                    return ZLinkStoreLifetime
                                                                            .afterFailure(
                                                                                    cause,
                                                                                    locations
                                                                                            .readCreationTerminal(
                                                                                                    operation,
                                                                                                    OPEN))
                                                                            .thenCompose(
                                                                                    read ->
                                                                                            read
                                                                                                            instanceof
                                                                                                            ZLinkCreationTerminalFound
                                                                                                                    found
                                                                                                    ? completedOrExcluded(
                                                                                                            found
                                                                                                                    .terminalEnvelope(),
                                                                                                            target,
                                                                                                            () ->
                                                                                                                    resumeOrCreate(
                                                                                                                            newOperation(),
                                                                                                                            actorId,
                                                                                                                            actorType,
                                                                                                                            requestEnvelope,
                                                                                                                            getOrCreate,
                                                                                                                            deadline,
                                                                                                                            excluding(
                                                                                                                                    excludedTargets,
                                                                                                                                    target),
                                                                                                                            terminal,
                                                                                                                            acceptedCreation))
                                                                                                    : failAfterSubmission(
                                                                                                            reservation,
                                                                                                            submittedRequest,
                                                                                                            failure));
                                                                });
                                            });
                        });
    }

    private CompletionStage<Void> awaitAcceptedReservation(
            Creation creation,
            ZLinkMeshNodeDescriptor target,
            ZLinkObjectReservation reservation,
            long deadline) {
        if (creation == null || !target.rid().equals(node.status().routingId())) {
            return CompletableFuture.completedFuture(null);
        }
        creation.reservedAs(reservation);
        return creation.awaitOpen(deadline)
                .exceptionallyCompose(
                        failure ->
                                locations
                                        .abort(reservation, OPEN)
                                        .handle((ignored, abortFailure) -> null)
                                        .thenCompose(
                                                ignored ->
                                                        CompletableFuture.failedFuture(
                                                                unwrap(failure))));
    }

    private CompletionStage<ZLinkActorCreateResult> failAfterSubmission(
            ZLinkObjectReservation reservation, CompletionStage<?> request, Throwable failure) {
        Throwable cause = unwrap(failure);
        if (!ZLinkJavaDurableRequest.wasDefinitelyNotSubmitted(request)) {
            return CompletableFuture.failedFuture(cause);
        }
        try {
            return locations
                    .abort(reservation, OPEN)
                    .handle((ignored, abortFailure) -> null)
                    .thenCompose(
                            ignored ->
                                    CompletableFuture.<ZLinkActorCreateResult>failedFuture(cause));
        } catch (RuntimeException abortFailure) {
            return CompletableFuture.failedFuture(cause);
        }
    }

    /**
     * A target that registers no Entry Spot type accepting the Actor type refuses before the
     * factory runs (Actor model section 6.3); the requester then excludes that host run generation,
     * as for a failed Reserve, and picks another candidate.
     */
    private CompletionStage<ZLinkActorCreateResult> completedOrExcluded(
            byte[] envelope,
            ZLinkMeshNodeDescriptor target,
            Supplier<CompletionStage<ZLinkActorCreateResult>> retry) {
        return completedResult(envelope, target.meshName(), target.rid(), retry);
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
            return serializeTarget(actorId, () -> executeTarget(request, null, closed));
        }
        var created = serializeTarget(actorId, () -> executeTarget(request, creation, null));
        return creation == null ? created : creation.untilLost(created);
    }

    @Override
    public CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> create(
            ZLinkInternalMeshNode.ActorCreateRequest request, Creation acceptedCreation) {
        var created =
                serializeTarget(
                        request.intent().actorId(),
                        () -> executeTarget(request, acceptedCreation, null));
        return acceptedCreation.untilLost(created);
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> executeTarget(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            Creation creation,
            ZLinkFrameworkException closed) {
        var operation =
                new ZLinkCreationOperationIdentity(
                        request.sourceNodeRid(), request.sourceNodeGeneration(),
                        request.operationHigh(), request.operationLow());
        return locations
                .readCreationTerminal(operation, OPEN)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkCreationTerminalFound found) {
                                return verifiedResponse(found.terminalEnvelope());
                            }
                            if (closed != null)
                                return executeReserved(request, operation, null, closed);
                            return activationAdmission.admit(
                                    "Actor '" + request.intent().actorId() + "'",
                                    () -> awaitRetirement(request, operation, creation),
                                    full -> executeReserved(request, operation, creation, full));
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> awaitRetirement(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation) {
        var intent = request.intent();
        return ZLinkObjectCreationDeadline.runWithinDeadline(
                        intent.deadlineUnixMs(),
                        () ->
                                actors.awaitReservedActorRetirement(
                                        intent.actorId(), intent.reservation().objectGeneration()))
                .handle((ignored, failure) -> failure)
                .thenCompose(failure -> executeReserved(request, operation, creation, failure));
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> executeReserved(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            Throwable preparationFailure) {
        String key = ZLinkAuthorityKeyCodec.actor(request.intent().actorId());
        return locations
                .read(key, OPEN)
                .thenCompose(
                        read -> {
                            ZLinkFrameworkException expired =
                                    System.currentTimeMillis() >= request.intent().deadlineUnixMs()
                                            ? ZLinkObjectCreationDeadline.exceeded(null)
                                            : null;
                            if (!(read instanceof ZLinkAuthoritySnapshot snapshot)) {
                                return replayAfterConflict(
                                        operation, unavailable("Actor reservation is missing"));
                            }
                            ZLinkObjectReservation reservation;
                            try {
                                reservation = validateReservation(request, key, snapshot);
                            } catch (ZLinkFrameworkException invalid) {
                                return replayAfterConflict(operation, invalid);
                            }
                            if (creation != null) {
                                creation.reservedAs(reservation);
                                try {
                                    creation.requireHeld(reservation.targetOwner());
                                } catch (ZLinkFrameworkException lost) {
                                    return abortReserved(request, reservation, lost);
                                }
                            }
                            if (expired != null) {
                                return abortReserved(request, reservation, expired);
                            }
                            if (preparationFailure != null) {
                                return abortReserved(request, reservation, preparationFailure);
                            }
                            boolean accepts;
                            try {
                                accepts = acceptsNewActor.test(request.intent().stableType());
                            } catch (RuntimeException failure) {
                                return abortReserved(request, reservation, failure);
                            }
                            if (!accepts) {
                                return abortReserved(
                                        request,
                                        reservation,
                                        frameworkFailure(
                                                ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                "Target has no Entry Spot that accepts this Actor type"));
                            }
                            return ZLinkCreationRequest.read(
                                            locations,
                                            snapshot.pendingCreation().orElseThrow(),
                                            OPEN)
                                    .handle(
                                            (stored, failure) ->
                                                    failure == null
                                                            ? createFromRecord(
                                                                    request,
                                                                    operation,
                                                                    creation,
                                                                    snapshot,
                                                                    reservation,
                                                                    stored)
                                                            : abortReserved(
                                                                    request, reservation, failure))
                                    .thenCompose(stage -> stage);
                        });
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> createFromRecord(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkCreationOperationIdentity operation,
            Creation creation,
            ZLinkAuthoritySnapshot snapshot,
            ZLinkObjectReservation reservation,
            Optional<byte[]> stored) {
        var intent = request.intent();
        if (System.currentTimeMillis() >= intent.deadlineUnixMs()) {
            return abortReserved(request, reservation, ZLinkObjectCreationDeadline.exceeded(null));
        }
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
                            ZLinkEncodedPayload.from(application.payload()), serializer);
        } catch (IllegalArgumentException invalid) {
            return failReserved(request, operation, reservation, actorCreateFailed(invalid));
        }
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actors.createReservedActor(
                                        intent.actorId(),
                                        intent.stableType(),
                                        createRequest,
                                        snapshot.objectGeneration(),
                                        snapshot.authorityOwnerGeneration(),
                                        intent.deadlineUnixMs(),
                                        creation))
                .thenCompose(
                        result -> {
                            // §5.1: a result under an ended lease is neither recorded nor used.
                            if (creation != null) creation.requireHeld(reservation.targetOwner());
                            return completeTarget(
                                    request, operation, creation, snapshot, reservation, result);
                        })
                .exceptionallyCompose(
                        failure -> {
                            var cause = unwrap(failure);
                            if (cause
                                    instanceof ZLinkObjectCreationDeadline.ApplicationFailure app) {
                                return failReserved(
                                        request,
                                        operation,
                                        reservation,
                                        actorCreateFailed(app.getCause()));
                            }
                            return abortReserved(request, reservation, cause);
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
            ZLinkAuthoritySnapshot snapshot,
            ZLinkObjectReservation reservation,
            ZLinkActorCreateResult result) {
        if (result instanceof ZLinkActorCreateResult.Rejected rejected) {
            byte[] envelope =
                    terminalEnvelope(
                            new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                    ZLinkServiceM6BWireCodec.ActorCreateResult.REJECTED, null),
                            rejected.reply(),
                            0,
                            FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
            ZLinkCreationOperationTerminal terminal =
                    terminal(
                            operation,
                            reservation,
                            ZLinkCreationTerminalState.REJECTED,
                            envelope,
                            request.intent().deadlineUnixMs());
            return locations
                    .reject(reservation, terminal, OPEN)
                    .thenCompose(
                            status ->
                                    status == ZLinkObjectRejectResult.REJECTED
                                                    || status
                                                            == ZLinkObjectRejectResult
                                                                    .ALREADY_REJECTED
                                            ? response(envelope)
                                            : replayAfterConflict(
                                                    operation,
                                                    unavailable(
                                                            "Actor rejection lost its reservation")));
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
                        snapshot.objectGeneration(),
                        meshName,
                        node.status().routingId());
        byte[] envelope =
                terminalEnvelope(
                        new ZLinkServiceM6BWireCodec.ActorCreateTerminal(
                                ZLinkServiceM6BWireCodec.ActorCreateResult.CREATED, published),
                        reply,
                        0,
                        FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
        ZLinkCreationOperationTerminal terminal =
                terminal(
                        operation,
                        reservation,
                        ZLinkCreationTerminalState.CREATED,
                        envelope,
                        request.intent().deadlineUnixMs());
        var current = snapshot.requireActor(request.intent().actorId());
        byte[] ready =
                authorities.encode(
                        ZLinkActorAuthorityPayloadCodec.State.READY,
                        request.intent().stableType(),
                        request.intent().actorId(),
                        current.currentSpotId(),
                        current.currentSpotGeneration(),
                        current.currentSpotKind(),
                        snapshot.ownerId(),
                        snapshot.ownerLeaseGeneration(),
                        meshName,
                        node.status().routingId(),
                        node.status().lifecycleGeneration());
        CompletionStage<Void> ownerOpen;
        if (creation == null) {
            actors.locations.ensureOwnerAdmissionOpen();
            ownerOpen = CompletableFuture.completedFuture(null);
        } else {
            ownerOpen = creation.awaitOpen(request.intent().deadlineUnixMs());
        }
        return ownerOpen.thenCompose(
                opened -> {
                    if (System.currentTimeMillis() >= request.intent().deadlineUnixMs()) {
                        return CompletableFuture.failedFuture(
                                ZLinkObjectCreationDeadline.exceeded(null));
                    }
                    Supplier<CompletionStage<ZLinkObjectCommitResult>> write =
                            () -> locations.commit(reservation, ready, terminal, OPEN);
                    return (creation == null ? write.get() : creation.writeReady(write))
                            .thenCompose(
                                    status -> {
                                        if (status == ZLinkObjectCommitResult.COMMITTED
                                                || status
                                                        == ZLinkObjectCommitResult
                                                                .ALREADY_COMMITTED) {
                                            return actors.locations
                                                    .setActorRef(
                                                            request.intent().stableType(),
                                                            actor.actorId(),
                                                            published)
                                                    .thenCompose(
                                                            ignored ->
                                                                    actors.confirmReady(
                                                                            actor.actorId(),
                                                                            ZLinkAuthorityStored
                                                                                    .created(
                                                                                            snapshot,
                                                                                            ready)
                                                                                    .snapshot(
                                                                                            reservation
                                                                                                    .authorityKey())))
                                                    .thenCompose(ignored -> response(envelope));
                                        }
                                        return actors.discardReservedActor(
                                                        actor.actorId(),
                                                        reservation.objectGeneration())
                                                .thenCompose(
                                                        ignored ->
                                                                replayAfterConflict(
                                                                        operation,
                                                                        unavailable(
                                                                                "Actor Ready commit lost its reservation")));
                                    });
                });
    }

    private ZLinkObjectReservation validateReservation(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            String key,
            ZLinkAuthoritySnapshot snapshot) {
        var fence = request.intent().reservation();
        var allocation = snapshot.allocation();
        var pending =
                snapshot.pendingCreation()
                        .orElseThrow(() -> unavailable("Actor creation projection is missing"));
        if (!pending.reservationId().equals(fence.reservationId())) {
            throw unavailable("stale Actor create reservation");
        }
        var authority = snapshot.requireActor(request.intent().actorId());
        boolean current =
                authority.state() == ZLinkActorAuthorityPayloadCodec.State.CREATING
                        && authority.actorId().equals(request.intent().actorId())
                        && authority.stableType().equals(request.intent().stableType())
                        && authority.meshName().equals(meshName)
                        && authority.nodeRid().equals(node.status().routingId())
                        && authority.nodeGeneration() == node.status().lifecycleGeneration()
                        && allocation.state() == ZLinkPlacementAllocationState.PENDING
                        && allocation.objectKind() == ZLinkPlacementObjectKind.ACTOR
                        && allocation.stableType().equals(request.intent().stableType())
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
                                        ZLinkPlacementCapacityBundle.actor(
                                                Math.toIntExact(fence.pendingCapacityDelta())));
        if (!current) {
            throw unavailable("stale Actor create reservation");
        }
        return new ZLinkObjectReservation(
                key,
                snapshot.storeVersion(),
                snapshot.objectGeneration(),
                snapshot.authorityOwnerGeneration(),
                fence.reservationId(),
                allocation.descriptor(),
                allocation.descriptorLifecycleGeneration(),
                new ZLinkLocationOwnerToken(snapshot.ownerId(), snapshot.ownerLeaseGeneration()));
    }

    private CompletionStage<ZLinkInternalMeshNode.ActorCreateResponse> abortReserved(
            ZLinkInternalMeshNode.ActorCreateRequest request,
            ZLinkObjectReservation reservation,
            Throwable failure) {
        return ZLinkHandlerStages.fromStageSupplier(
                        () ->
                                actors.discardReservedActor(
                                        request.intent().actorId(), reservation.objectGeneration()))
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
                                locations
                                        .abort(reservation, OPEN)
                                        .thenCompose(
                                                ignored -> {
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
            ZLinkObjectReservation reservation,
            Throwable failure) {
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
        return actors.discardReservedActor(
                        request.intent().actorId(), reservation.objectGeneration())
                .thenCompose(ignored -> locations.abort(reservation, terminal, OPEN))
                .thenCompose(ignored -> response(envelope));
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

    private byte[] terminalEnvelope(
            ZLinkServiceM6BWireCodec.ActorCreateTerminal creation,
            ZLinkMessage reply,
            int terminalResult,
            int failureCode) {
        var application =
                reply == null
                        ? null
                        : new ZLinkServiceM6AWireCodec.ApplicationPayload(
                                "zlink.actor-create-reply",
                                LEGACY_JSON_CONTENT_TYPE,
                                ZLinkEncodedPayloadAccess.borrow(
                                        reply.toEncodedPayload(serializer)));
        return wire.encodeCreationOperationTerminal(
                new ZLinkServiceM6BWireCodec.ActorCreationTerminal(
                        terminalResult, failureCode, creation, application));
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
            byte[] envelope, String actorId) {
        return locations
                .read(ZLinkAuthorityKeyCodec.actor(actorId), OPEN)
                .thenCompose(
                        read -> {
                            if (read instanceof ZLinkAuthoritySnapshot snapshot) {
                                var descriptor = snapshot.allocation().descriptor();
                                return completedResult(
                                        envelope, descriptor.meshName(), descriptor.rid());
                            }
                            return completedResult(envelope, null, null);
                        });
    }

    private CompletionStage<ZLinkActorCreateResult> completedResult(
            byte[] envelope, String targetMeshName, RoutingId targetNodeRid) {
        return completedResult(envelope, targetMeshName, targetNodeRid, null);
    }

    private CompletionStage<ZLinkActorCreateResult> completedResult(
            byte[] envelope,
            String targetMeshName,
            RoutingId targetNodeRid,
            Supplier<CompletionStage<ZLinkActorCreateResult>> retry) {
        try {
            var terminal =
                    wire.decodeCreationOperationTerminal(envelope, targetMeshName, targetNodeRid);
            if (retry != null
                    && terminal.terminalResult() == RequestResult.INTERNAL_ERROR.value()
                    && terminal.failureCode() == FRAMEWORK_ERROR_CODE_ROUTE_NOT_CONNECTED_VALUE) {
                return retry.get();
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
                            : ZLinkMessage.fromEncoded(
                                    ZLinkEncodedPayload.from(application.payload()), serializer);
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
            Set<ZLinkMeshNodeDescriptorKey> excludedTargets,
            CompletableFuture<?> terminal) {
        return locationResolvers.selectPlacement(
                meshName,
                ZLinkPlacementObjectKind.ACTOR,
                actorType,
                node,
                excludedTargets,
                terminal);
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

    private static ZLinkMeshNodeDescriptorKey descriptorKey(ZLinkMeshNodeDescriptor descriptor) {
        return new ZLinkMeshNodeDescriptorKey(descriptor.meshName(), descriptor.rid());
    }

    private static Set<ZLinkMeshNodeDescriptorKey> excluding(
            Set<ZLinkMeshNodeDescriptorKey> current, ZLinkMeshNodeDescriptor descriptor) {
        var result = new HashSet<>(current);
        result.add(descriptorKey(descriptor));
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

    private static ZLinkServiceM6BWireCodec.ReservationFence reservationFence(
            ZLinkObjectReservation reservation) {
        return new ZLinkServiceM6BWireCodec.ReservationFence(
                reservation.reservationVersion(),
                reservation.storeVersion(),
                reservation.objectGeneration(),
                reservation.authorityOwnerGeneration(),
                reservation.targetDescriptor().rid(),
                reservation.targetDescriptorLifecycleGeneration(),
                reservation.targetOwner().ownerId(),
                reservation.targetOwner().leaseGeneration(),
                1);
    }

    private byte[] encodeCreateRequest(ZLinkMessage request) {
        byte[] encoded = ZLinkEncodedPayloadAccess.borrow(request.toEncodedPayload(serializer));
        return payloads.encodeApplicationPayload(
                new ZLinkServiceM6AWireCodec.ApplicationPayload(
                        "zlink.actor-create", LEGACY_JSON_CONTENT_TYPE, encoded));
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
