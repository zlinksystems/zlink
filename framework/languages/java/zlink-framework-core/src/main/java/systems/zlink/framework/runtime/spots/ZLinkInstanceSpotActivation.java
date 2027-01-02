package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.monitoring.ZLinkFlowOrigin;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendRecvMode;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchEvent;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.calls.ZLinkRelocatedOwnerFailure;
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkReceiveBatchBudget;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec.InstanceRouteFence;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkSpotCloseReason;
import systems.zlink.framework.spots.ZLinkSpotClosingContext;

import java.time.Duration;
import java.time.Instant;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ScheduledFuture;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class ZLinkInstanceSpotActivation extends SpotActivationBase<DefaultInstanceSpotContext>
        implements ZLinkSpotRelocationUnit.Source {
    private final ZLinkInstanceSpot spot;
    private final ZLinkStateLane stateLane = new ZLinkStateLane();
    private boolean resourcesClosed;
    private ScheduledFuture<?> idleCheck;
    private long idleTimeoutNanos;
    private volatile long lastActivityNanos = System.nanoTime();
    private InstanceRouteFence authorityFence;
    private String sealedStoreVersion;

    ZLinkInstanceSpotActivation(
            ZLinkSpotRuntime host,
            ZLinkSpotHandlerInvoker handlerInvoker,
            ZLinkInstanceSpot spot,
            ZLinkBackendSpot backendSpot,
            DefaultInstanceSpotContext context) {
        super(host, handlerInvoker, spot, backendSpot, context);
        this.spot = spot;
        if (context != null) {
            context.workers.onFinish(() -> lastActivityNanos = System.nanoTime());
        }
    }

    @Override
    public ZLinkInstanceSpotActivation activation() {
        return this;
    }

    @Override
    String meshName() {
        return context.meshName();
    }

    @Override
    public ZLinkUserSpotRelocationBarrier relocationBarrier(ZLinkActorSessionCoordinator actors) {
        return context.relocationBarrier();
    }

    @Override
    public boolean matchesAuthorityFence(ZLinkAuthoritySnapshot snapshot) {
        return authorityFenceMatches(
                snapshot.ownerId(),
                snapshot.ownerLeaseGeneration(),
                snapshot.authorityOwnerGeneration());
    }

    @Override
    public CompletionStage<Void> cleanupRelocationSource(
            ZLinkSpotLifecycle spots,
            ZLinkUserSpotRelocationBarrier barrier,
            long generation,
            Instant deadline) {
        return host.detachRelocatedInstanceSpotActivation(this);
    }

    ZLinkInstanceSpot spot() {
        return spot;
    }

    private <T> T inStateLane(Supplier<T> work) {
        return stateLane.awaitResult(work);
    }

    private <T> CompletionStage<T> onStateLane(Supplier<T> work) {
        return stateLane.runAsync(work);
    }

    CompletionStage<Void> handleDispatchEvent(ZLinkBackendSpotDispatchInfo info) {
        return onStateLane(
                        () ->
                                handleDispatchEventOnLane(info)
                                        ? drainRoutes()
                                        : CompletableFuture.<Void>completedFuture(null))
                .thenCompose(stage -> stage)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure == null) {
                                onStateLane(
                                        () -> {
                                            lastActivityNanos = System.nanoTime();
                                            return null;
                                        });
                            }
                        });
    }

    private boolean handleDispatchEventOnLane(ZLinkBackendSpotDispatchInfo info) {
        if (info.event() != ZLinkBackendSpotDispatchEvent.ROUTED_READABLE) {
            return false;
        }
        // The route drain only reads frames and submits each payload after its
        // header has been admitted. Wrapping the whole drain in the same
        // queue would make the payload admission wait behind its own active
        // turn.
        return true;
    }

    void setAuthorityFence(InstanceRouteFence route) {
        inStateLane(
                () -> {
                    authorityFence = Objects.requireNonNull(route, "route");
                    return null;
                });
    }

    boolean authorityFenceMatches(
            String ownerId, long ownerLeaseGeneration, long authorityOwnerGeneration) {
        return inStateLane(
                () ->
                        authorityFence == null
                                || authorityFence.ownerId().equals(ownerId)
                                        && authorityFence.leaseGeneration() == ownerLeaseGeneration
                                        && authorityFence.authorityOwnerGeneration()
                                                == authorityOwnerGeneration);
    }

    boolean authorityFenceMatches(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceRouteFence
                    route) {
        return context.nodeRid().equals(route.targetNodeRid())
                && context.spotId().equals(route.targetSpotId())
                && context.objectGeneration() == route.objectGeneration()
                && inStateLane(
                        () ->
                                authorityFence != null
                                        && authorityFence.targetNodeGeneration()
                                                == route.targetNodeGeneration()
                                        && authorityFence.ownerId().equals(route.ownerId())
                                        && authorityFence.leaseGeneration()
                                                == route.leaseGeneration()
                                        && authorityFence.authorityOwnerGeneration()
                                                == route.authorityOwnerGeneration());
    }

    void markSealedStoreVersion(String storeVersion) {
        inStateLane(
                () -> {
                    sealedStoreVersion = storeVersion;
                    return null;
                });
    }

    String sealedStoreVersion() {
        return inStateLane(() -> sealedStoreVersion);
    }

    long expectedNodeGeneration() {
        return inStateLane(
                () -> authorityFence == null ? -1 : authorityFence.targetNodeGeneration());
    }

    boolean hasExpectedNodeGeneration() {
        return inStateLane(() -> authorityFence != null);
    }

    long expectedAuthorityOwnerGeneration() {
        return inStateLane(
                () -> authorityFence == null ? -1 : authorityFence.authorityOwnerGeneration());
    }

    InstanceRouteFence authorityRouteFence() {
        return inStateLane(
                () -> {
                    if (authorityFence == null) {
                        throw new IllegalStateException(
                                "Instance Spot authority fence requested before it was established");
                    }
                    return authorityFence;
                });
    }

    void startIdleEviction(Duration timeout) {
        if (timeout == null || timeout.isZero()) {
            return;
        }
        long nanos;
        try {
            nanos = timeout.toNanos();
        } catch (ArithmeticException overflow) {
            nanos = Long.MAX_VALUE;
        }
        long timeoutNanos = Math.max(1L, nanos);
        IdleSchedule schedule =
                inStateLane(
                        () -> {
                            idleTimeoutNanos = timeoutNanos;
                            ScheduledFuture<?> previous = idleCheck;
                            idleCheck = null;
                            if (closeStarted() || resourcesClosed) {
                                return new IdleSchedule(previous, 0L);
                            }
                            return new IdleSchedule(previous, idleTimeoutNanos);
                        });
        if (schedule.previous() != null) {
            schedule.previous().cancel(false);
        }
        if (schedule.delayNanos() > 0L) {
            scheduleIdleCheck(schedule.delayNanos());
        }
    }

    private void scheduleIdleCheck(long delayNanos) {
        ScheduledFuture<?> scheduled =
                host.scheduleInstanceSpotIdleCheck(this::idleTimerFired, Math.max(1L, delayNanos));
        if (scheduled == null) {
            return;
        }
        ScheduledFuture<?> discarded =
                inStateLane(
                        () -> {
                            if (idleTimeoutNanos <= 0 || closeStarted() || resourcesClosed) {
                                return scheduled;
                            }
                            ScheduledFuture<?> previous = idleCheck;
                            idleCheck = scheduled;
                            return previous;
                        });
        if (discarded != null) {
            discarded.cancel(false);
        }
    }

    private boolean canScheduleIdleCheckOnLane() {
        if (idleTimeoutNanos <= 0 || closeStarted() || resourcesClosed) {
            return false;
        }
        return true;
    }

    private void idleTimerFired() {
        onStateLane(
                        () -> {
                            idleCheck = null;
                            return !closeStarted() && isIdleCandidateOnLane();
                        })
                .thenAccept(
                        idleCandidate -> {
                            if (!idleCandidate) {
                                rescheduleIdleCheck();
                                return;
                            }
                            context.awaitQuiescence()
                                    .whenComplete(
                                            (ignored, failure) -> {
                                                boolean stillIdle =
                                                        failure == null
                                                                && inStateLane(
                                                                        () ->
                                                                                !closeStarted()
                                                                                        && isIdleCandidateOnLane());
                                                if (!stillIdle) {
                                                    rescheduleIdleCheck();
                                                    return;
                                                }
                                                closeWithReason(
                                                        ZLinkSpotCloseReason.IDLE_EVICTED,
                                                        () -> null);
                                            });
                        });
    }

    private boolean isIdleCandidateOnLane() {
        long timeout = idleTimeoutNanos;
        return timeout > 0
                && !host.isClosing()
                && !host.isRelocating()
                && !context.workers.hasRunning()
                && System.nanoTime() - lastActivityNanos >= timeout
                && !context.hasActiveTimers();
    }

    private void rescheduleIdleCheck() {
        long delayNanos = inStateLane(() -> canScheduleIdleCheckOnLane() ? idleTimeoutNanos : 0L);
        if (delayNanos > 0) {
            scheduleIdleCheck(delayNanos);
        }
    }

    private CompletionStage<Void> drainRoutes() {
        CompletionStage<Void> tail = CompletableFuture.completedFuture(null);
        ZLinkReceiveBatchBudget batch = new ZLinkReceiveBatchBudget();
        while (batch.canReceiveNext()) {
            ZLinkBackendReceived received = backendSpot.recvRoute(ZLinkBackendRecvMode.DONT_WAIT);
            if (received == null) {
                return tail;
            }
            batch.record(
                    ZLinkReceiveBatchBudget.bytesOf(
                            received.parts(),
                            received.applicationMetadataSize(),
                            received.acceptedJournalRecordSize()));
            CompletionStage<Void> dispatched =
                    admitRoute(received)
                            .whenComplete(
                                    (ignored, failure) -> {
                                        if (failure != null
                                                && ZLinkRelocatedOwnerFailure.matches(failure)) {
                                            received.close();
                                        }
                                    });
            tail = tail.thenCombine(dispatched, (ignored, done) -> null);
        }
        return tail;
    }

    CompletionStage<Void> admitRoute(ZLinkBackendReceived received) {
        return admitRoute(received, null);
    }

    CompletionStage<Void> admitRoute(
            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
        // Before publication the activation owns admission for the retained first request.
        boolean published = host.isPublished(this);
        var hostRejection =
                published
                        ? host.spotHostAdmissionFailure(context.spotId())
                        : host.spotCloseFailure(context.spotId());
        if (hostRejection != null) {
            received.close();
            if (admission != null) admission.completeExceptionally(hostRejection);
            return CompletableFuture.failedFuture(hostRejection);
        }
        CompletableFuture<Void> accepted =
                admission == null ? new CompletableFuture<>() : admission;
        accepted.whenComplete(
                (ignored, failure) -> {
                    if (failure != null) {
                        if (!ZLinkRelocatedOwnerFailure.matches(failure)) received.close();
                    } else {
                        received.requestProgress().peerAdmitted();
                    }
                });
        long routeBytes =
                ZLinkReceiveBatchBudget.bytesOf(
                        received.parts(),
                        received.applicationMetadataSize(),
                        received.acceptedJournalRecordSize());
        Supplier<CompletionStage<Void>> operation =
                () -> {
                    try {
                        ParsedPacket observed = null;
                        ZLinkFlowContext.State flow = null;
                        if (host.flowCaptureEnabled()) {
                            try {
                                observed = ZLinkSpotRuntime.parsePacket(received.parts(), true);
                                flow = ZLinkSpotFlowFrame.fromEnvelopeHeader(observed.header());
                            } catch (
                                    systems.zlink.framework.errors.ZLinkFrameworkException
                                            invalidEnvelope) {
                                failRouteInvalidFlow(received, invalidEnvelope);
                                accepted.complete(null);
                                received.close();
                                return CompletableFuture.completedFuture(null);
                            }
                        }
                        var inboundFlow =
                                observed != null && flow == null
                                        ? ZLinkFlowContext.create(ZLinkFlowOrigin.INBOUND)
                                        : flow;
                        CompletionStage<Void> queued =
                                enqueueRoute(
                                        received,
                                        () ->
                                                host.dispatchQueuedInstanceMessage(
                                                        this, received, inboundFlow),
                                        accepted);
                        if (observed != null) {
                            try (var ignored = ZLinkFlowContext.enter(inboundFlow)) {
                                host.traceSpotRouteFlow(
                                        systems.zlink.framework.runtime.internal.diagnostics
                                                .ZLinkMessageFlowOutcome.RECEIVED,
                                        received.isRequest()
                                                ? systems.zlink.framework.runtime.internal
                                                        .diagnostics.ZLinkDispatchMessageKind
                                                        .REQUEST
                                                : systems.zlink.framework.runtime.internal
                                                        .diagnostics.ZLinkDispatchMessageKind.SEND,
                                        observed.packetName(),
                                        received.requestSeq(),
                                        context.spotId());
                            }
                        }
                        return queued;
                    } catch (RuntimeException | Error failure) {
                        accepted.completeExceptionally(failure);
                        closeRouteReceived(received);
                        throw failure;
                    }
                };
        var origin =
                systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue.Origin
                        .LOCAL;
        // A message that came before the Spot is published is already retained, so its job does not
        // wait (04-application-job-queue-and-backpressure §3). It also has to be in the owner queue
        // before publication opens that queue: the first message runs first, the others follow it.
        CompletionStage<Void> dispatched =
                published
                                || systems.zlink.framework.runtime.internal.dispatch
                                        .ZLinkApplicationJobContext.hasTransferableQueuedOwnership()
                        ? host.admitExistingOrNewApplicationJob(
                                context, origin, routeBytes, operation)
                        : host.admitImmediateApplicationJob(context, origin, routeBytes, operation);
        return dispatched.whenComplete(
                (done, failure) -> {
                    if (failure != null) {
                        accepted.completeExceptionally(failure);
                    }
                });
    }

    private CompletionStage<Void> enqueueRoute(
            ZLinkBackendReceived received,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        if (received.acceptedJournalRecordSize() == 0) {
            return context.enqueueMessage(received, null, operation, admission);
        }
        if (!received.hasDirectReplyPath()) {
            return context.enqueueMessage(
                    received, received::acceptedJournalRecord, operation, admission);
        }
        var replyRoute =
                host.registerRelocationReplyLazy(
                        received::acceptedJournalRecord,
                        received,
                        context.spotId(),
                        backendSpot.lifecycleGeneration());
        return context.enqueueMessage(
                        received,
                        replyRoute::record,
                        () ->
                                operation
                                        .get()
                                        .whenComplete(
                                                (ignored, failure) -> replyRoute.completeLocal()),
                        admission)
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) replyRoute.completeLocal();
                        });
    }

    @Override
    CompletionStage<Void> appendSpotHandler(
            CompletionStage<Void> tail, Supplier<CompletionStage<Void>> operation) {
        return tail.thenCompose(ignored -> operation.get());
    }

    CompletionStage<Void> closeAsync(ZLinkSpotCloseReason reason, Instant deadline) {
        return onStateLane(
                        () -> {
                            context.sealClosingAdmission();
                            drainRoutes();
                            return null;
                        })
                .thenCompose(ignored -> closingStage(reason, deadline))
                .handle((ignored, failure) -> finishCleanup(failure, closeResourcesAsync()))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> closingStage(ZLinkSpotCloseReason reason, Instant deadline) {
        return context.runClosing(
                () ->
                        context.workers.beforeClosing(
                                waited -> {
                                    Instant effectiveDeadline =
                                            host.resolveClosingDeadline(reason, deadline, waited);
                                    return closingCallback(
                                            () ->
                                                    spot.onClosing(
                                                            new ZLinkSpotClosingContext(
                                                                    reason, effectiveDeadline)));
                                }));
    }

    CompletionStage<Boolean> closeExplicit() {
        Instant queuedDeadline = host.defaultCloseDeadline(Instant.now());
        return closeWithReason(ZLinkSpotCloseReason.EXPLICIT_CLOSE, () -> queuedDeadline);
    }

    private CompletionStage<Boolean> closeWithReason(
            ZLinkSpotCloseReason reason, Supplier<Instant> deadline) {
        var attempt = reserveClose(() -> createCloseCoordinator(reason, deadline));
        return attempt.execute(run -> enqueueClose(attempt.coordinator(), run, reason)).copy();
    }

    private CompletionStage<Boolean> enqueueClose(
            ZLinkSpotCloseCoordinator coordinator,
            Supplier<CompletionStage<Boolean>> run,
            ZLinkSpotCloseReason reason) {
        long ownerGeneration = expectedAuthorityOwnerGeneration();
        if (ownerGeneration != -1) context.retainClose(ownerGeneration, coordinator);
        var result = new CompletableFuture<Boolean>();
        return context.enqueueClose(
                        () ->
                                closeOnLifecycle(coordinator, run, reason, ownerGeneration)
                                        .thenAccept(result::complete),
                        message ->
                                host.dispatchQueuedInstanceMessage(
                                        this, (ZLinkBackendReceived) message, null),
                        this::hasCommittedClose)
                .thenCompose(ignored -> result)
                .exceptionallyCompose(
                        failure -> {
                            Throwable cause = unwrapCompletion(failure);
                            return ZLinkRelocatedOwnerFailure.matches(cause)
                                    ? CompletableFuture.failedFuture(
                                            systems.zlink.framework.runtime.messaging
                                                    .ZLinkFrameworkErrorOrigin.framework(
                                                    systems.zlink.framework.errors
                                                            .ZLinkFrameworkErrorKind.UNAVAILABLE,
                                                    "Spot is sealed for relocation"))
                                    : CompletableFuture.failedFuture(cause);
                        })
                .whenComplete(
                        (closed, failure) -> {
                            boolean uncommitted =
                                    !coordinator.committed()
                                            && !ZLinkSpotCloseCoordinator.isUncertainCommit(
                                                    failure);
                            if (coordinator.isDiscarded()
                                    || coordinator.finished()
                                    || uncommitted) {
                                context.releaseClose(
                                        expectedAuthorityOwnerGeneration(), coordinator);
                            }
                            if (uncommitted) {
                                clearUncommittedClose(coordinator);
                                if (reason == ZLinkSpotCloseReason.IDLE_EVICTED) {
                                    rescheduleIdleCheck();
                                }
                            }
                        });
    }

    private CompletionStage<Boolean> closeOnLifecycle(
            ZLinkSpotCloseCoordinator coordinator,
            Supplier<CompletionStage<Boolean>> run,
            ZLinkSpotCloseReason reason,
            long registeredOwnerGeneration) {
        // An activation that ended before Ready leaves no incarnation to close
        // (06-spot-address-messaging §7).
        if (inStateLane(() -> authorityFence == null || resourcesClosed))
            return CompletableFuture.completedFuture(false);
        CloseStart start =
                inStateLane(
                        () -> {
                            boolean retryIdle =
                                    reason == ZLinkSpotCloseReason.IDLE_EVICTED
                                            && !isIdleCandidateOnLane();
                            if (retryIdle) {
                                return new CloseStart(true, null);
                            }
                            ScheduledFuture<?> previous = idleCheck;
                            idleCheck = null;
                            return new CloseStart(false, previous);
                        });
        if (start.cancelledIdleCheck() != null) {
            start.cancelledIdleCheck().cancel(false);
        }
        if (start.retryIdle()) return CompletableFuture.completedFuture(false);
        // A Close requested during preparation acquires its authority fence before this turn.
        if (registeredOwnerGeneration == -1) {
            context.retainClose(expectedAuthorityOwnerGeneration(), coordinator);
        }
        return run.get()
                .whenComplete(
                        (closed, failure) -> {
                            if (coordinator.committed() && context.execution != null) {
                                context.execution.close(failure);
                            }
                        })
                .thenCompose(
                        closed ->
                                !closed && !coordinator.committed()
                                        ? host.discardStaleInstanceSpotActivation(this)
                                        : CompletableFuture.completedFuture(closed));
    }

    private ZLinkSpotCloseCoordinator createCloseCoordinator(
            ZLinkSpotCloseReason reason, Supplier<Instant> deadline) {
        var coordinatorOwner = new AtomicReference<ZLinkSpotCloseCoordinator>();
        var coordinator =
                new ZLinkSpotCloseCoordinator(
                        () ->
                                host.sealInstanceSpotAuthority(
                                        this, () -> coordinatorOwner.get().markCommitted()),
                        List.of(
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            return context.ownerQueue().commitLifecycleTransition();
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            context.sealTimerAdmission();
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            drainRoutes();
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.onClosing(
                                        () -> closingStage(reason, deadline.get())),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            backendSpot.closeInstanceSpot();
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(context::closeTimersAsync),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            context.closeHandlerInstances();
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            context.closeBackendSpot();
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () -> {
                                            host.retireInstanceSpotActivation(this);
                                            return CompletableFuture.completedFuture(null);
                                        }),
                                ZLinkSpotCloseCoordinator.Step.operation(
                                        () ->
                                                host.completeInstanceSpotClose(this)
                                                        .thenApply(
                                                                released -> {
                                                                    if (!released) {
                                                                        throw new IllegalStateException(
                                                                                "Instance"
                                                                                        + " Spot"
                                                                                        + " authority"
                                                                                        + " changed"
                                                                                        + " during"
                                                                                        + " Close");
                                                                    }
                                                                    return null;
                                                                }))),
                        failure -> host.reportSpotLifecycleFailure(context.spotId(), failure),
                        this::markClosingCommitted);
        coordinatorOwner.set(coordinator);
        coordinator.setUncertainResolver(
                failedDecision ->
                        host.reconcileUncertainInstanceSpotClose(
                                this, coordinator, failedDecision));
        return coordinator;
    }

    void resumeCommittedClose(ZLinkSpotCloseCoordinator coordinator) {
        var attempt = coordinator.reserve();
        attempt.execute(run -> enqueueClose(coordinator, run, ZLinkSpotCloseReason.EXPLICIT_CLOSE));
    }

    void releaseUncommittedCloseIfIdle(ZLinkSpotCloseCoordinator coordinator) {
        if (clearUncommittedCloseIfIdle(coordinator)) {
            context.releaseClose(expectedAuthorityOwnerGeneration(), coordinator);
        }
    }

    CompletionStage<Void> replayMessage(
            ZLinkBackendReceived received, ZLinkFlowContext.State inboundFlow) {
        return replayRouteMessage(received, inboundFlow, context::runLifecycleExecution);
    }

    CompletionStage<Void> closeResourcesAsync() {
        return closeResourcesAsync(context::closeResourcesAsync);
    }

    CompletionStage<Void> detachResourcesAsync() {
        return closeResourcesAsync(context::detachResourcesAsync);
    }

    private CompletionStage<Void> closeResourcesAsync(
            java.util.function.Supplier<CompletionStage<Void>> releaseContext) {
        return onStateLane(
                        () -> {
                            if (resourcesClosed) {
                                return null;
                            }
                            resourcesClosed = true;
                            ScheduledFuture<?> previous = idleCheck;
                            idleCheck = null;
                            return new CloseResources(previous);
                        })
                .thenCompose(
                        start -> {
                            if (start == null) {
                                return CompletableFuture.completedFuture(null);
                            }
                            if (start.cancelledIdleCheck() != null) {
                                start.cancelledIdleCheck().cancel(false);
                            }
                            backendSpot.closeInstanceSpot();
                            closeActiveRouteReceives();
                            return releaseContext.get();
                        });
    }

    private record IdleSchedule(ScheduledFuture<?> previous, long delayNanos) {}

    private record CloseStart(boolean retryIdle, ScheduledFuture<?> cancelledIdleCheck) {}

    private record CloseResources(ScheduledFuture<?> cancelledIdleCheck) {}
}
