package systems.zlink.framework.runtime.spots;

import static zlink.framework.service.v1.ServiceWireV1.FrameworkErrorCode.FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.contracts.sockets.RequestResult;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRequestResult;
import systems.zlink.framework.runtime.internal.backend.ZLinkRequestFailureMapping;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.service.ServiceWireValidator;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorReply;

import java.time.Duration;
import java.time.Instant;
import java.util.ArrayList;
import java.util.HashMap;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;
import java.util.function.Supplier;

/** Keeps source-process reply capabilities outside relocation payloads. */
final class ZLinkSpotRelocationReplyRoutes {
    private static final int MAX_ROUTES = 4_096;
    private static final Duration RETENTION = Duration.ofHours(24);

    private final Map<OperationId, Route> routes = new HashMap<>();
    final ZLinkStateLane stateLane;

    ZLinkSpotRelocationReplyRoutes() {
        this(new ZLinkStateLane());
    }

    /** Tests pass the lane to hold its turn without reflection. */
    ZLinkSpotRelocationReplyRoutes(ZLinkStateLane stateLane) {
        this.stateLane = stateLane;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    private <T> CompletionStage<T> onStateLane(Supplier<T> work) {
        return stateLane.runAsync(work);
    }

    Registration register(
            WireRecord acceptedRecord,
            ZLinkBackendReceived received,
            String spotId,
            long objectGeneration) {
        var frozen = ZLinkServiceFrozenRecordCodec.decodeSpot(acceptedRecord);
        OperationId operation = new OperationId(frozen.operationHigh(), frozen.operationLow());
        if (frozen.replyRouteId().isEmpty()) {
            return new Registration(this, operation, received::close, false);
        }
        RegistrationPlan plan =
                inStateLane(
                        () ->
                                registerOnLane(
                                        frozen,
                                        operation,
                                        spotId,
                                        objectGeneration,
                                        received::close));
        Consumer<List<Message>> reply = received.reply();
        if (reply == null) {
            inStateLane(
                    () -> {
                        if (routes.get(plan.operation()) == plan.route()) {
                            routes.remove(plan.operation());
                        }
                        return null;
                    });
            throw new IllegalStateException("accepted request has no source reply capability");
        }
        inStateLane(
                () -> {
                    if (routes.get(plan.operation()) == plan.route()) {
                        plan.route().delivery =
                                parts -> {
                                    List<Message> messages =
                                            parts.stream().map(Message::from).toList();
                                    try {
                                        reply.accept(messages);
                                        return CompletableFuture.completedFuture(null);
                                    } catch (RuntimeException failure) {
                                        messages.forEach(Message::close);
                                        return CompletableFuture.failedFuture(failure);
                                    }
                                };
                        plan.route().failure =
                                error -> {
                                    List<Message> messages =
                                            ZLinkFrameworkErrorReply.create(
                                                    error.kind(),
                                                    ZLinkFrameworkErrorReply.remoteErrorMessage(
                                                            error),
                                                    ZLinkFrameworkErrorOrigin.frameworkMetadata());
                                    try {
                                        reply.accept(messages);
                                        return CompletableFuture.completedFuture(null);
                                    } catch (RuntimeException failure) {
                                        messages.forEach(Message::close);
                                        return CompletableFuture.failedFuture(failure);
                                    }
                                };
                    }
                    return null;
                });
        return plan.registration();
    }

    private RegistrationPlan registerOnLane(
            ZLinkServiceFrozenRecordCodec.DecodedSpot frozen,
            OperationId operation,
            String spotId,
            long objectGeneration,
            Runnable relocationRelease) {
        removeExpired(Instant.now());
        if (routes.size() >= MAX_ROUTES) {
            throw new IllegalStateException("Spot relocation reply-route registry is full");
        }
        Route route =
                new Route(
                        false,
                        spotId,
                        objectGeneration,
                        frozen.sourceOwnerId(),
                        frozen.sourceOwnerLeaseGeneration(),
                        frozen.sourceNodeRid(),
                        frozen.sourceNodeGeneration(),
                        frozen.replyRouteId().orElseThrow(),
                        Instant.now().plus(RETENTION));
        Route previous = routes.putIfAbsent(operation, route);
        if (previous != null) {
            throw new IllegalStateException("duplicate accepted relocation operation identity");
        }
        return new RegistrationPlan(
                operation, route, new Registration(this, operation, relocationRelease, true));
    }

    LazyRegistration registerLazy(
            Supplier<WireRecord> acceptedRecord,
            ZLinkBackendReceived received,
            String spotId,
            long objectGeneration) {
        return new LazyRegistration(
                acceptedRecord, record -> register(record, received, spotId, objectGeneration));
    }

    Registration registerActor(
            WireRecord acceptedRecord,
            String actorId,
            long objectGeneration,
            Function<List<byte[]>, CompletionStage<Void>> reply,
            Function<ZLinkFrameworkException, CompletionStage<Void>> failure,
            Runnable relocationRelease) {
        return inStateLane(
                () ->
                        registerActorOnLane(
                                acceptedRecord,
                                actorId,
                                objectGeneration,
                                reply,
                                failure,
                                relocationRelease));
    }

    private Registration registerActorOnLane(
            WireRecord acceptedRecord,
            String actorId,
            long objectGeneration,
            Function<List<byte[]>, CompletionStage<Void>> reply,
            Function<ZLinkFrameworkException, CompletionStage<Void>> failure,
            Runnable relocationRelease) {
        Objects.requireNonNull(reply, "reply");
        Objects.requireNonNull(relocationRelease, "relocationRelease");
        var frozen = ZLinkServiceFrozenRecordCodec.decodeActor(acceptedRecord);
        if (!frozen.actorId().equals(actorId) || frozen.objectGeneration() != objectGeneration) {
            throw new IllegalArgumentException(
                    "accepted Actor reply capability differs from its object fence");
        }
        OperationId operation = new OperationId(frozen.operationHigh(), frozen.operationLow());
        if (frozen.replyRouteId().isEmpty()) {
            return new Registration(this, operation, relocationRelease, false);
        }
        removeExpired(Instant.now());
        if (routes.size() >= MAX_ROUTES) {
            throw new IllegalStateException("Actor relocation reply-route registry is full");
        }
        Route route =
                new Route(
                        true,
                        actorId,
                        objectGeneration,
                        frozen.sourceOwnerId(),
                        frozen.sourceOwnerLeaseGeneration(),
                        frozen.sourceNodeRid(),
                        frozen.sourceNodeGeneration(),
                        frozen.replyRouteId().orElseThrow(),
                        Instant.now().plus(RETENTION));
        route.delivery = parts -> reply.apply(parts.stream().map(byte[]::clone).toList());
        route.failure = Objects.requireNonNull(failure, "failure");
        Route previous = routes.putIfAbsent(operation, route);
        if (previous != null) {
            throw new IllegalStateException("duplicate accepted relocation operation identity");
        }
        return new Registration(this, operation, relocationRelease, true);
    }

    LazyRegistration registerActorLazy(
            Supplier<WireRecord> acceptedRecord,
            String actorId,
            long objectGeneration,
            Function<List<byte[]>, CompletionStage<Void>> reply,
            Function<ZLinkFrameworkException, CompletionStage<Void>> failure,
            Runnable relocationRelease) {
        return new LazyRegistration(
                acceptedRecord,
                record ->
                        registerActor(
                                record,
                                actorId,
                                objectGeneration,
                                reply,
                                failure,
                                relocationRelease));
    }

    /** Removes the route in lane order without waiting; the caller is a completion callback. */
    void completeLocal(OperationId operation) {
        stateLane.runNowOrQueue(() -> routes.remove(operation));
    }

    CompletionStage<Void> bindCommittedAsync(
            Map<String, List<ZLinkQueuedWireRecord>> journal, TargetFence target) {
        return stateLane.runNowOrQueue(
                () -> {
                    List<Route> selected = new ArrayList<>();
                    journal.forEach(
                            (lane, queued) -> {
                                boolean actor = lane.startsWith("actor:");
                                if (actor || lane.equals("spot")) {
                                    for (var record : queued) {
                                        selectForBinding(record.payload(), actor, target, selected);
                                    }
                                }
                            });
                    selected.forEach(route -> route.target = target);
                    return null;
                });
    }

    CompletionStage<Void> clearCommittedAsync(TargetFence target) {
        return stateLane.runNowOrQueue(
                () -> {
                    for (var route : routes.values()) {
                        if (route.target == target) {
                            route.target = null;
                        }
                    }
                    return null;
                });
    }

    private void selectForBinding(
            WireRecord acceptedRecord, boolean actor, TargetFence target, List<Route> selected) {
        if (actor) {
            var frozen = ZLinkServiceFrozenRecordCodec.decodeActor(acceptedRecord);
            if (frozen.replyRouteId().isEmpty()) return;
            selected.add(
                    requireBindableRoute(
                            new OperationId(frozen.operationHigh(), frozen.operationLow()),
                            frozen.sourceOwnerId(),
                            frozen.sourceOwnerLeaseGeneration(),
                            target,
                            true));
        } else {
            var frozen = ZLinkServiceFrozenRecordCodec.decodeSpot(acceptedRecord);
            if (frozen.replyRouteId().isEmpty()) return;
            selected.add(
                    requireBindableRoute(
                            new OperationId(frozen.operationHigh(), frozen.operationLow()),
                            frozen.sourceOwnerId(),
                            frozen.sourceOwnerLeaseGeneration(),
                            target,
                            false));
        }
    }

    private Route requireBindableRoute(
            OperationId operation,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            TargetFence target,
            boolean actor) {
        Route route = routes.get(operation);
        if (route == null
                || !route.sourceOwnerId.equals(sourceOwnerId)
                || route.sourceOwnerLeaseGeneration != sourceOwnerLeaseGeneration
                || route.target != null && !route.target.sameBinding(target)) {
            throw new IllegalStateException(
                    actor
                            ? "committed Actor relocation reply capability is unavailable"
                            : "committed relocation reply capability is unavailable");
        }
        return route;
    }

    /** The bound instance identifies the capture that owns a route. */
    static final class TargetFence {
        private final RoutingId nodeRid;
        private final long nodeGeneration;
        private final long attemptGeneration;

        TargetFence(RoutingId nodeRid, long nodeGeneration, long attemptGeneration) {
            this.nodeRid = Objects.requireNonNull(nodeRid, "targetNodeRid");
            if (nodeGeneration == 0 || attemptGeneration <= 0) {
                throw new IllegalArgumentException(
                        "committed target reply fence requires a non-zero target node"
                                + " generation and a positive target attempt generation");
            }
            this.nodeGeneration = nodeGeneration;
            this.attemptGeneration = attemptGeneration;
        }

        // An equivalent binding may be renewed by a different capture.
        private boolean sameBinding(TargetFence other) {
            return nodeRid.equals(other.nodeRid)
                    && nodeGeneration == other.nodeGeneration
                    && attemptGeneration == other.attemptGeneration;
        }
    }

    /**
     * Expired-owner terminal (spec 28 §4.4): every pending request of this object without an
     * observed terminal receives {@code Unavailable} once on its original reply route. A route
     * whose target reply is being delivered already has its terminal; one-way sends have no route.
     * A reply after the requester's own deadline has no waiter, so the original deadline stays
     * authoritative.
     */
    CompletionStage<Void> failUnavailable(boolean actor, String objectId, long objectGeneration) {
        List<Route> pending =
                inStateLane(
                        () -> {
                            removeExpired(Instant.now());
                            List<Route> selected = new ArrayList<>();
                            for (Route route : routes.values()) {
                                if (route.actor == actor
                                        && route.spotId.equals(objectId)
                                        && route.objectGeneration == objectGeneration
                                        && route.failure != null
                                        && !route.delivered
                                        && !route.relayInProgress) {
                                    route.delivered = true;
                                    selected.add(route);
                                }
                            }
                            return selected;
                        });
        var unavailable =
                new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.UNAVAILABLE,
                        "relocation source owner lease expired before authority settled");
        List<CompletableFuture<?>> notifications = new ArrayList<>();
        for (Route route : pending) {
            try {
                notifications.add(route.failure.apply(unavailable).toCompletableFuture());
            } catch (RuntimeException failure) {
                notifications.add(CompletableFuture.failedFuture(failure));
            }
        }
        return CompletableFuture.allOf(notifications.toArray(CompletableFuture[]::new));
    }

    CompletionStage<Ack> relay(Relay relay, RoutingId transportSource) {
        Objects.requireNonNull(relay, "relay");
        Objects.requireNonNull(transportSource, "transportSource");
        RouteSelection selection =
                inStateLane(
                        () -> {
                            removeExpired(Instant.now());
                            Route route = routes.get(relay.operation());
                            if (route == null
                                    || route.target == null
                                    || !route.spotId.equals(relay.spotId())
                                    || route.objectGeneration != relay.objectGeneration()
                                    || !route.sourceOwnerId.equals(relay.sourceOwnerId())
                                    || route.sourceOwnerLeaseGeneration
                                            != relay.sourceOwnerLeaseGeneration()
                                    || !route.sourceNodeRid.equals(relay.sourceNodeRid())
                                    || route.sourceNodeGeneration != relay.sourceNodeGeneration()
                                    || !transportSource.equals(route.target.nodeRid)
                                    || route.target.nodeGeneration != relay.targetNodeGeneration()
                                    || route.target.attemptGeneration
                                            != relay.targetAttemptGeneration()
                                    || route.replyRouteId != relay.replyRouteId()
                                    || relay.hopCount() < 0
                                    || relay.hopCount()
                                            > ServiceWireValidator.BOUNDS.messageFollowHopCount) {
                                return RouteSelection.notAcknowledged();
                            }
                            return claimTerminal(route);
                        });
        return deliverTerminal(
                selection,
                relay.parts(),
                RequestResult.OK.value(),
                FRAMEWORK_ERROR_CODE_UNSPECIFIED_VALUE);
    }

    private RouteSelection claimTerminal(Route route) {
        if (route.delivered) {
            return RouteSelection.alreadyTerminal();
        }
        if (route.relayInProgress || route.delivery == null) {
            return RouteSelection.notAcknowledged();
        }
        route.relayInProgress = true;
        return RouteSelection.delivery(route);
    }

    private CompletionStage<Ack> deliverTerminal(
            RouteSelection selection, List<byte[]> parts, int terminalResult, int failureCode) {
        if (selection.ack() != null) return CompletableFuture.completedFuture(selection.ack());
        Route route = selection.route();
        CompletionStage<Void> delivery;
        try {
            delivery =
                    Objects.requireNonNull(
                            terminalResult == RequestResult.OK.value()
                                    ? route.delivery.deliver(parts)
                                    : route.failure.apply(
                                            ZLinkRequestFailureMapping.receivedFailure(
                                                    ZLinkBackendRequestResult.fromWireTerminal(
                                                                    terminalResult)
                                                            .toFrameworkErrorKind(failureCode),
                                                    "relocated request failed",
                                                    failureCode,
                                                    ZLinkFrameworkErrorOrigin.frameworkMetadata())),
                            "relocation reply delivery result");
        } catch (RuntimeException failure) {
            inStateLane(
                    () -> {
                        route.relayInProgress = false;
                        return null;
                    });
            return CompletableFuture.failedFuture(failure);
        }
        return delivery.thenApply(
                        ignored -> {
                            inStateLane(
                                    () -> {
                                        route.relayInProgress = false;
                                        route.delivered = true;
                                        return null;
                                    });
                            return Ack.TERMINAL_RECEIVED;
                        })
                .exceptionallyCompose(
                        failure -> {
                            inStateLane(
                                    () -> {
                                        route.relayInProgress = false;
                                        return null;
                                    });
                            return CompletableFuture.failedFuture(failure);
                        });
    }

    int size() {
        return inStateLane(
                () -> {
                    removeExpired(Instant.now());
                    return routes.size();
                });
    }

    private void removeExpired(Instant now) {
        routes.entrySet().removeIf(entry -> !entry.getValue().expiresAt.isAfter(now));
    }

    enum Ack {
        NOT_ACKNOWLEDGED,
        TERMINAL_RECEIVED,
        ALREADY_TERMINAL
    }

    record OperationId(long high, long low) {
        OperationId {
            if (high == 0 && low == 0) {
                throw new IllegalArgumentException("operation identity must not be zero");
            }
        }
    }

    record Relay(
            OperationId operation,
            long replyRouteId,
            String spotId,
            long objectGeneration,
            String sourceOwnerId,
            long sourceOwnerLeaseGeneration,
            RoutingId sourceNodeRid,
            long sourceNodeGeneration,
            long targetNodeGeneration,
            long targetAttemptGeneration,
            int hopCount,
            List<byte[]> parts) {
        Relay {
            Objects.requireNonNull(operation, "operation");
            Objects.requireNonNull(spotId, "spotId");
            Objects.requireNonNull(sourceOwnerId, "sourceOwnerId");
            Objects.requireNonNull(sourceNodeRid, "sourceNodeRid");
            parts = parts.stream().map(byte[]::clone).toList();
            // sourceNodeGeneration/targetNodeGeneration are node
            // lifecycle-generation opaque equality tokens (.NET ulong, spec
            // 01-glossary "Lifecycle generation"): full range, only zero is
            // unassigned, so a signed `<= 0` sentinel wrongly rejects a
            // legitimate negative-as-long value (bit 63 set). The other
            // fields here (objectGeneration, sourceOwnerLeaseGeneration,
            // targetAttemptGeneration) are spec-bounded to
            // `1..long.MaxValue`, so `<= 0` is correct for them. ReplyRouteId
            // is separately a non-zero u64 identity (spec 51 §11).
            if (replyRouteId == 0
                    || objectGeneration <= 0
                    || sourceOwnerLeaseGeneration <= 0
                    || sourceNodeGeneration == 0
                    || targetNodeGeneration == 0
                    || targetAttemptGeneration <= 0) {
                throw new IllegalArgumentException("reply relay fence contains an invalid value");
            }
        }

        @Override
        public List<byte[]> parts() {
            return parts.stream().map(byte[]::clone).toList();
        }
    }

    static final class Registration {
        private final ZLinkSpotRelocationReplyRoutes owner;
        private final OperationId operation;
        private final Runnable relocationRelease;
        private volatile boolean transferred;
        private final boolean request;
        private final AtomicBoolean released = new AtomicBoolean();

        private Registration(
                ZLinkSpotRelocationReplyRoutes owner,
                OperationId operation,
                Runnable relocationRelease,
                boolean request) {
            this.owner = owner;
            this.operation = operation;
            this.relocationRelease = relocationRelease;
            this.request = request;
        }

        void completeLocal() {
            if (!released.compareAndSet(false, true)) return;
            discardLocal();
        }

        private void discardLocal() {
            if (request) {
                owner.completeLocal(operation);
            }
        }

        void releaseForRelocation() {
            if (!released.compareAndSet(false, true)) return;
            // A rejected admission also releases the record. Its queue outcome must confirm
            // the transfer before the original request can receive its receipt.
            transferred = true;
            relocationRelease.run();
        }
    }

    static final class LazyRegistration {
        private final Supplier<WireRecord> recordSupplier;
        private final Function<WireRecord, Registration> registration;
        private final ZLinkStateLane stateLane = new ZLinkStateLane();
        private WireRecord record;
        private Registration delegate;
        private boolean completedLocally;

        private LazyRegistration(
                Supplier<WireRecord> recordSupplier,
                Function<WireRecord, Registration> registration) {
            this.recordSupplier = Objects.requireNonNull(recordSupplier, "recordSupplier");
            this.registration = Objects.requireNonNull(registration, "registration");
        }

        WireRecord record() {
            WireRecord existing =
                    inStateLane(
                            () -> {
                                if (completedLocally)
                                    throw new IllegalStateException(
                                            "completed dispatch cannot enter relocation");
                                return record;
                            });
            if (existing != null) return existing;
            WireRecord supplied =
                    Objects.requireNonNull(
                            recordSupplier.get(), "accepted record supplier returned null");
            Registration created = registration.apply(supplied);
            return inStateLane(
                    () -> {
                        if (completedLocally)
                            throw new IllegalStateException(
                                    "completed dispatch cannot enter relocation");
                        if (record == null) {
                            record = supplied;
                            delegate = created;
                        }
                        return record;
                    });
        }

        void completeLocal() {
            stateLane
                    .runNowOrQueue(
                            () -> {
                                if (delegate == null) completedLocally = true;
                                return delegate;
                            })
                    .thenAccept(
                            current -> {
                                if (current != null) current.completeLocal();
                            });
        }

        boolean releaseTransferredRoute() {
            var current = inStateLane(() -> delegate);
            if (current == null || !current.transferred) return false;
            current.discardLocal();
            return true;
        }

        void releaseForRelocation() {
            record();
            Registration current = inStateLane(() -> delegate);
            current.releaseForRelocation();
        }

        void discardLocal() {
            stateLane
                    .runNowOrQueue(
                            () -> {
                                completedLocally = true;
                                return delegate;
                            })
                    .thenAccept(
                            current -> {
                                if (current != null) current.discardLocal();
                            });
        }

        private <T> T inStateLane(Supplier<T> work) {
            return stateLane.awaitResult(work);
        }
    }

    private static final class Route {
        private final boolean actor;
        private final String spotId;
        private final long objectGeneration;
        private final String sourceOwnerId;
        private final long sourceOwnerLeaseGeneration;
        private final RoutingId sourceNodeRid;
        private final long sourceNodeGeneration;
        private final long replyRouteId;
        private final Instant expiresAt;
        private Delivery delivery;
        private Function<ZLinkFrameworkException, CompletionStage<Void>> failure;
        private TargetFence target;
        private boolean relayInProgress;
        private boolean delivered;

        private Route(
                boolean actor,
                String spotId,
                long objectGeneration,
                String sourceOwnerId,
                long sourceOwnerLeaseGeneration,
                RoutingId sourceNodeRid,
                long sourceNodeGeneration,
                long replyRouteId,
                Instant expiresAt) {
            this.actor = actor;
            this.spotId = spotId;
            this.objectGeneration = objectGeneration;
            this.sourceOwnerId = sourceOwnerId;
            this.sourceOwnerLeaseGeneration = sourceOwnerLeaseGeneration;
            this.sourceNodeRid = sourceNodeRid;
            this.sourceNodeGeneration = sourceNodeGeneration;
            this.replyRouteId = replyRouteId;
            this.expiresAt = expiresAt;
        }
    }

    private record RegistrationPlan(
            OperationId operation, Route route, Registration registration) {}

    private record RouteSelection(Route route, Ack ack) {
        private static RouteSelection delivery(Route route) {
            return new RouteSelection(route, null);
        }

        private static RouteSelection notAcknowledged() {
            return new RouteSelection(null, Ack.NOT_ACKNOWLEDGED);
        }

        private static RouteSelection alreadyTerminal() {
            return new RouteSelection(null, Ack.ALREADY_TERMINAL);
        }
    }

    @FunctionalInterface
    private interface Delivery {
        CompletionStage<Void> deliver(List<byte[]> parts);
    }
}
