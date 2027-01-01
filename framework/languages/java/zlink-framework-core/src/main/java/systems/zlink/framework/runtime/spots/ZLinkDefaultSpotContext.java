package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.actors.ZLinkActor;
import systems.zlink.framework.configuration.ZLinkSpotRelocationCoordinationMode;
import systems.zlink.framework.configuration.ZLinkUserSpotExecutionMode;
import systems.zlink.framework.errors.ZLinkConfigurationException;
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.actors.ZLinkActorDispatchTarget;
import systems.zlink.framework.runtime.handlers.ZLinkHandlerStages;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.execution.ZLinkConfirmedReplay;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionAvailability;
import systems.zlink.framework.runtime.internal.execution.ZLinkQueuedWireRecord;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.execution.ZLinkWorkerShutdown;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.messaging.ZLinkFrameworkErrorOrigin;
import systems.zlink.framework.spots.ZLinkEntrySpot;
import systems.zlink.framework.spots.ZLinkEntrySpotContext;
import systems.zlink.framework.spots.ZLinkIoWorkerTask;
import systems.zlink.framework.spots.ZLinkSpot;
import systems.zlink.framework.spots.ZLinkSpotContext;
import systems.zlink.framework.spots.ZLinkSpotHandlerRegistry;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyCall;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyCompletion;
import systems.zlink.framework.spots.ZLinkSpotRelocationReadyOutcome;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkWorkerCall;
import systems.zlink.framework.spots.ZLinkWorkerTask;

import java.time.Duration;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.ConcurrentHashMap;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.Supplier;

final class DefaultEntrySpotContext implements ZLinkEntrySpotContext, SpotDispatchLine {
    private final ZLinkSpotContextHost host;
    final ZLinkWorkerShutdown.Owner workers;
    private final ZLinkWorkerPool workerPool;
    private final ZLinkSpotHandlerLoader handlerLoader;
    private final RoutingId nodeRid;
    private final ZLinkBackendSpot backendSpot;
    private final DefaultSpotOutbound outbound;
    private final ZLinkSerialExecutionQueue dispatchQueue;
    private final ZLinkSerialExecutionQueue infrastructureQueue;
    private final ZLinkSpotSerialExecutor serials;
    private final ZLinkHandlerInstanceOwner handlerInstances;
    private final ZLinkEntrySpotTimerSurface timerSurface;
    private final ZLinkSpotTimerRegistry timers;
    private volatile ZLinkLocationRuntime.Execution execution;
    final Map<String, ZLinkSpotTimerRegistry> actorTimers = new ConcurrentHashMap<>();
    private final ZLinkSpotHandlerCatalog handlerCatalog =
            new ZLinkSpotHandlerCatalog(
                    "EntrySpot handler registration is only allowed while configure is running");
    private ZLinkEntrySpot<?> entrySpot;

    DefaultEntrySpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot) {
        this.host = host;
        this.workers = new ZLinkWorkerShutdown.Owner(backendSpot.spotId());
        this.workerPool = workerPool;
        this.handlerLoader = handlerLoader;
        this.nodeRid = nodeRid;
        this.backendSpot = backendSpot;
        this.dispatchQueue =
                new ZLinkSerialExecutionQueue(
                        host.serialExecutor(), ZLinkExecutionLanePolicy.spot());
        this.infrastructureQueue =
                new ZLinkSerialExecutionQueue(
                        host.infrastructureExecutor(), ZLinkExecutionLanePolicy.spot());
        this.serials =
                ZLinkSpotSerialExecutor.forEntrySpot(
                        dispatchQueue, infrastructureQueue, host.serialExecutor());
        this.outbound = host.createContextOutbound(meshName, backendSpot, nodeRid);
        this.handlerInstances = host.createHandlerInstances();
        this.timerSurface = new ZLinkEntrySpotTimerSurface(this);
        this.timers =
                host.createTimerRegistry(
                        spotId(),
                        handlerInstances,
                        ZLinkSpotTimerRegistry.Dispatch.withExecution(
                                () -> execution,
                                (timerName, operation) ->
                                        ZLinkHandlerStages.fromStageSupplier(
                                                () ->
                                                        enqueueDispatch(
                                                                () ->
                                                                        host.runWithOutbound(
                                                                                outbound,
                                                                                operation)))));
        timers.setSpot(timerSurface);
    }

    @Override
    public void requireExecution() {
        serials.requireExecution(true);
    }

    @Override
    public int spotKind() {
        return 1;
    }

    @Override
    public String spotId() {
        return backendSpot.spotId();
    }

    @Override
    public long objectGeneration() {
        return backendSpot.lifecycleGeneration();
    }

    @Override
    public RoutingId nodeRid() {
        return nodeRid;
    }

    @Override
    public ZLinkSpotOutbound outbound() {
        return outbound;
    }

    @Override
    public DefaultSpotOutbound dispatchOutbound() {
        return outbound;
    }

    @Override
    public ZLinkSpotHandlerRegistry handlers() {
        return handlerCatalog;
    }

    @Override
    public ZLinkSpotHandlerCatalog handlerCatalog() {
        return handlerCatalog;
    }

    void setEntrySpot(ZLinkEntrySpot<?> entrySpot) {
        this.entrySpot = entrySpot;
    }

    ZLinkEntrySpot<?> entrySpot() {
        return entrySpot;
    }

    @Override
    public CompletionStage<Void> destroyActor(ZLinkActor actor) {
        return host.destroyActorFromEntry(nodeRid, actor);
    }

    @Override
    public CompletionStage<ZLinkTimer> addTimer(
            String name, Duration period, Class<?> handlerType, ZLinkTimerOptions options) {
        String actorId =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentActorDispatch();
        if (actorId != null) {
            return actorTimer(actorId).add(name, period, handlerType, options);
        }
        return timers.add(name, period, handlerType, options);
    }

    CompletionStage<Void> registerExecution(ZLinkLocationRuntime locations) {
        execution = locations.execution(() -> false, () -> {});
        ZLinkSpotCloseCallAccess.executionPolicy(dispatchQueue, new EntryExecution(execution));
        execution.onResume(
                () -> {
                    serials.resumeExecution();
                    timers.resumePending();
                    actorTimers.values().forEach(ZLinkSpotTimerRegistry::resumePending);
                });
        return execution.ready();
    }

    record EntryExecution(ZLinkLocationRuntime.Execution location)
            implements ZLinkSpotCloseCallAccess.ExecutionPolicy, ZLinkExecutionAvailability {
        @Override
        public void check(boolean application) {
            if (application) location.check(true);
        }

        @Override
        public void checkStarted(boolean application) {
            if (application) location.checkStarted(true);
        }

        @Override
        public ZLinkSpotCloseCallAccess.StartOutcome tryStart(boolean application) {
            return application
                    ? location.tryStart(true)
                    : ZLinkSpotCloseCallAccess.StartOutcome.ALLOW;
        }

        @Override
        public boolean paused() {
            return location.paused();
        }

        @Override
        public void onResume(Runnable action) {
            location.onResume(action);
        }

        @Override
        public void lifecycleSettled() {}
    }

    CompletionStage<Void> closeTimersAsync() {
        List<CompletableFuture<?>> closing = new ArrayList<>();
        closing.add(timers.closeAsync().toCompletableFuture());
        actorTimers
                .values()
                .forEach(timer -> closing.add(timer.closeAsync().toCompletableFuture()));
        actorTimers.clear();
        return CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new))
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(failure, serials.closeAsync()))
                .thenCompose(stage -> stage);
    }

    @Override
    public ZLinkHandlerInstanceOwner handlerInstances() {
        return handlerInstances;
    }

    void closeHandlerInstances() {
        handlerInstances.close();
    }

    CompletionStage<Void> closeResourcesAsync() {
        if (execution != null) execution.close();
        return closeTimersAsync()
                .whenComplete(
                        (ignored, failure) -> {
                            try {
                                closeHandlerInstances();
                            } finally {
                                backendSpot.close();
                            }
                        });
    }

    void sealTimerAdmission() {
        timers.freeze();
        actorTimers.values().forEach(ZLinkSpotTimerRegistry::freeze);
    }

    void collectRunning(java.util.List<String> items) {
        serials.collectRunning(items, spotId());
    }

    CompletionStage<Void> awaitAllLanes(ZLinkSerialExecutionQueue.Quiescence spotScope) {
        return serials.awaitAllLanes(spotScope);
    }

    @Override
    public CompletionStage<Void> enqueueDispatch(Supplier<CompletionStage<Void>> operation) {
        return enqueueDispatch(operation, null);
    }

    CompletionStage<Void> enqueueDispatch(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueApplication(
                dispatchQueue,
                () ->
                        runApplicationExecution(
                                null, false, () -> host.runEntryDispatch(this, operation)),
                admission);
    }

    /** Runs Entry Spot lifecycle callbacks on the owning Spot gate (Handler turn §2). */
    @Override
    public CompletionStage<Void> enqueueLifecycle(Supplier<CompletionStage<Void>> operation) {
        return dispatchQueue.enqueueLifecycleBarrier(
                () ->
                        runApplicationExecution(
                                null, false, () -> host.runEntryDispatch(this, operation)));
    }

    @Override
    public CompletionStage<Void> enqueueInfrastructureDispatch(
            Supplier<CompletionStage<Void>> operation) {
        Objects.requireNonNull(operation, "operation");
        return ZLinkSpotCloseCallAccess.enqueueApplication(
                infrastructureQueue, () -> host.runEntryDispatch(this, operation), null);
    }

    @Override
    public CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Objects.requireNonNull(actorId, "actorId");
        return host.enqueueActorDispatch(
                serials,
                actorId,
                () -> runApplicationExecution(actorId, false, operation),
                release,
                admission,
                header,
                payload);
    }

    @Override
    public CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Objects.requireNonNull(actorId, "actorId");
        return host.enqueueActorDispatch(
                serials,
                actorId,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                () -> runApplicationExecution(actorId, false, operation),
                relocationRelease,
                admission,
                header,
                payload);
    }

    @Override
    public <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
        Objects.requireNonNull(work, "work");
        return new DefaultZLinkWorkerCall<>(workerPool, work, workers);
    }

    @Override
    public <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
        Objects.requireNonNull(work, "work");
        return new DefaultZLinkIoWorkerCall<>(workerPool, work, workers);
    }

    private CompletionStage<Void> runApplicationExecution(
            String actorId, boolean yieldAllowed, Supplier<CompletionStage<Void>> operation) {
        var execution =
                new systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .ApplicationExecution(
                        spotId(), actorId, false, yieldAllowed, ignored -> false);
        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterApplicationExecution(execution)) {
            return systems.zlink.framework.runtime.actors.ZLinkDeferredActorJoinHandlerScope.run(
                    host.deferredActorJoinRuntimeScope(),
                    candidate -> host.isActorAtSpot(candidate, spotId()),
                    operation);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    byte[] freezeActorTimerRelocationEnvelope(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.get(actorId);
        return ZLinkSpotTimerRelocationEnvelope.encode(
                registry == null
                        ? new ZLinkSpotTimerRegistry.FrozenTimers(List.of())
                        : registry.freeze());
    }

    void resumeActorTimersAfterRelocationAbort(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.get(actorId);
        if (registry != null) {
            registry.resume();
        }
    }

    void stageActorTimerRelocationEnvelope(String actorId, byte[] envelope) {
        actorTimer(actorId)
                .stageRestore(
                        ZLinkSpotTimerRelocationEnvelope.decode(
                                envelope,
                                name ->
                                        loadActorTimerHandler(
                                                entrySpot.getClass().getClassLoader(), name)));
    }

    void publishStagedActorTimerRelocation(String actorId) {
        actorTimer(actorId).publishStagedRestore();
    }

    void closeActorTimers(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.remove(actorId);
        if (registry != null) {
            registry.close();
        }
    }

    private ZLinkSpotTimerRegistry actorTimer(String actorId) {
        return actorTimers.computeIfAbsent(
                actorId,
                key -> {
                    ZLinkSpotTimerRegistry timer =
                            host.createTimerRegistry(
                                    spotId(),
                                    handlerInstances,
                                    ZLinkSpotTimerRegistry.Dispatch.withExecution(
                                            () -> execution,
                                            (timerName, operation) ->
                                                    host.runActorTimerDispatch(
                                                            serials,
                                                            key,
                                                            () ->
                                                                    runApplicationExecution(
                                                                            key,
                                                                            serials
                                                                                    .usesSharedExecutionGate(),
                                                                            () ->
                                                                                    host
                                                                                            .runWithOutbound(
                                                                                                    outbound,
                                                                                                    operation)))));
                    timer.setSpot(timerSurface);
                    return timer;
                });
    }

    void closeRegistration() {
        handlerCatalog.closeRegistration(
                (handlerTypes, subscriptions) ->
                        handlerLoader.load(
                                entrySpot.getClass(), handlerTypes, subscriptions, this::addTimer));
    }

    void bindSubscriptions(ZLinkBackendSpot spot) {
        for (var subscription : handlerCatalog.subscriptions()) {
            spot.setSubscription(subscription.channelName(), subscription.topic());
        }
    }

    private static Class<?> loadActorTimerHandler(ClassLoader loader, String name) {
        try {
            return Class.forName(name, false, loader);
        } catch (ClassNotFoundException error) {
            throw new ZLinkConfigurationException(
                    "timer handler is not available on the relocation target: " + name, error);
        }
    }

    ZLinkActorDispatchTarget actorDispatchTarget() {
        return serials;
    }
}

final class DefaultSpotContext implements ZLinkSpotContext, SpotDispatchLine {
    final systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution;

    private final ZLinkSpotContextHost host;
    final ZLinkWorkerShutdown.Owner workers;
    private final ZLinkWorkerPool workerPool;
    private final ZLinkSpotHandlerLoader handlerLoader;
    private final RoutingId nodeRid;
    final ZLinkBackendSpot backendSpot;
    private final long objectGeneration;
    private final DefaultSpotOutbound outbound;
    final ZLinkSpotTimerRegistry timers;
    private final ZLinkHandlerInstanceOwner handlerInstances;
    final ZLinkSpotSerialExecutor serials;
    private volatile ZLinkActor joiningActor;
    private volatile java.util.UUID joiningRelocationId;

    private final AtomicReference<CompletableFuture<Boolean>> closeRegistration =
            new AtomicReference<>();
    private java.util.function.BooleanSupplier closeCommitted = () -> false;
    final Map<String, ZLinkSpotTimerRegistry> actorTimers = new ConcurrentHashMap<>();
    private final ZLinkUserSpotExecutionMode executionMode;
    private final ZLinkSpotRelocationCoordinationMode relocationCoordinationMode;
    private final boolean instanceSpot;
    // The relocation barrier and readiness waiter share one C2 ownership
    // region: a readiness claim must observe the same relocation boundary as
    // the barrier that later consumes it.
    final ZLinkStateLane relocationStateLane = new ZLinkStateLane();
    private RelocationReadyWaiter relocationReadyWaiter;
    private ZLinkUserSpotRelocationBarrier relocationBarrier;
    private final ZLinkSpotHandlerCatalog handlerCatalog =
            new ZLinkSpotHandlerCatalog(
                    "SPOT handler registration is only allowed while configure is running");
    private ZLinkSpot<?> spot;

    DefaultSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot) {
        this(
                host,
                workerPool,
                handlerLoader,
                meshName,
                nodeRid,
                backendSpot,
                new ZLinkSerialExecutionQueue(
                        host.serialExecutor(), ZLinkExecutionLanePolicy.spot()),
                ZLinkUserSpotExecutionMode.SPOT_WIDE,
                false);
    }

    DefaultSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot,
            ZLinkSerialExecutionQueue dispatchQueue) {
        this(
                host,
                workerPool,
                handlerLoader,
                meshName,
                nodeRid,
                backendSpot,
                dispatchQueue,
                ZLinkUserSpotExecutionMode.SPOT_WIDE,
                false);
    }

    DefaultSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot,
            ZLinkSerialExecutionQueue dispatchQueue,
            ZLinkUserSpotExecutionMode executionMode,
            boolean instanceSpot) {
        this(
                host,
                workerPool,
                handlerLoader,
                meshName,
                nodeRid,
                backendSpot,
                dispatchQueue,
                executionMode,
                instanceSpot,
                ZLinkSpotRelocationCoordinationMode.FRAMEWORK_MANAGED);
    }

    DefaultSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot,
            ZLinkSerialExecutionQueue dispatchQueue,
            ZLinkUserSpotExecutionMode executionMode,
            boolean instanceSpot,
            ZLinkSpotRelocationCoordinationMode relocationCoordinationMode) {
        this.host = host;
        this.workers = new ZLinkWorkerShutdown.Owner(backendSpot.spotId());
        this.workerPool = workerPool;
        this.handlerLoader = handlerLoader;
        this.nodeRid = nodeRid;
        this.backendSpot = backendSpot;
        this.objectGeneration = backendSpot.lifecycleGeneration();
        this.executionMode = Objects.requireNonNull(executionMode, "executionMode");
        this.relocationCoordinationMode =
                Objects.requireNonNull(relocationCoordinationMode, "relocationCoordinationMode");
        this.instanceSpot = instanceSpot;
        this.serials =
                new ZLinkSpotSerialExecutor(
                        dispatchQueue,
                        host.infrastructureExecutor(),
                        host.serialExecutor(),
                        executionMode,
                        instanceSpot);
        this.handlerInstances = host.createHandlerInstances();
        this.outbound = host.createContextOutbound(meshName, backendSpot, nodeRid);
        execution = instanceSpot ? null : host.execution(this);
        this.timers =
                host.createTimerRegistry(
                        backendSpot.spotId(),
                        handlerInstances,
                        ZLinkSpotTimerRegistry.Dispatch.withExecution(
                                () -> execution,
                                (timerName, operation) ->
                                        enqueueTimerDispatch(
                                                timerName,
                                                () -> host.runWithOutbound(outbound, operation))));
        ZLinkSpotCloseCallAccess.executionPolicy(serials.spotQueue, execution);
        if (execution != null)
            execution.onResume(
                    () -> {
                        serials.resumeExecution();
                        timers.resumePending();
                        actorTimers.values().forEach(ZLinkSpotTimerRegistry::resumePending);
                    });
    }

    ZLinkSpot<?> spot() {
        return spot;
    }

    boolean steady() {
        return !closeCommitted.getAsBoolean() && serials.spotQueue.steady();
    }

    void setSpot(ZLinkSpot<?> spot) {
        if (spot.context() != this) {
            throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.INVALID_OPERATION,
                    "SPOT must expose the context provided by the runtime: "
                            + spot.getClass().getName());
        }
        this.spot = spot;
        timers.setSpot(spot);
        actorTimers.values().forEach(timer -> timer.setSpot(spot));
    }

    @Override
    public void requireExecution() {
        serials.requireExecution(true);
    }

    @Override
    public String spotId() {
        return backendSpot.spotId();
    }

    @Override
    public long objectGeneration() {
        return objectGeneration;
    }

    @Override
    public RoutingId nodeRid() {
        return nodeRid;
    }

    @Override
    public ZLinkSpotOutbound outbound() {
        return outbound;
    }

    @Override
    public ZLinkSpotRelocationReadyCall relocationReady() {
        return this::deferRelocationReady;
    }

    @Override
    public DefaultSpotOutbound dispatchOutbound() {
        return outbound;
    }

    @Override
    public ZLinkSpotHandlerRegistry handlers() {
        return handlerCatalog;
    }

    @Override
    public ZLinkSpotHandlerCatalog handlerCatalog() {
        return handlerCatalog;
    }

    CompletionStage<Void> runJoined(
            ZLinkActor actor,
            java.util.UUID relocationId,
            Supplier<CompletionStage<Void>> callback) {
        joiningActor = actor;
        joiningRelocationId = relocationId;
        return ZLinkHandlerStages.fromStageSupplier(callback)
                .whenComplete(
                        (ignored, failure) -> {
                            joiningActor = null;
                            joiningRelocationId = null;
                        });
    }

    @Override
    public CompletionStage<Void> leaveActor(ZLinkActor actor) {
        rejectAfterRelocationReady("leaveActor");
        boolean joining =
                actor == joiningActor
                        && ZLinkSpotCloseCallAccess.isLifecycleCurrent(serials.spotQueue);
        java.util.UUID capturedRelocationId = joining ? joiningRelocationId : null;
        return host.leaveActor(
                actor,
                spotId(),
                joining,
                capturedRelocationId == null
                        ? null
                        : () ->
                                actor == joiningActor
                                                && java.util.Objects.equals(
                                                        joiningRelocationId, capturedRelocationId)
                                        ? capturedRelocationId
                                        : null);
    }

    @Override
    public CompletionStage<Boolean> close() {
        rejectAfterRelocationReady("close");
        ZLinkSpotCloseCallAccess.ensureAllowed(serials.spotQueue);
        return host.closeSpot(this);
    }

    @Override
    public CompletionStage<ZLinkTimer> addTimer(
            String name, Duration period, Class<?> handlerType, ZLinkTimerOptions options) {
        rejectAfterRelocationReady("addTimer");
        String actorId =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentActorDispatch();
        if (actorId != null) {
            return actorTimer(actorId).add(name, period, handlerType, options);
        }
        return timers.add(name, period, handlerType, options);
    }

    private CompletionStage<Void> closeTimerRegistrationsAsync() {
        List<CompletableFuture<?>> closing = new ArrayList<>();
        closing.add(timers.closeAsync().toCompletableFuture());
        actorTimers
                .values()
                .forEach(registry -> closing.add(registry.closeAsync().toCompletableFuture()));
        actorTimers.clear();
        return CompletableFuture.allOf(closing.toArray(CompletableFuture[]::new));
    }

    CompletionStage<Void> discardActivationPreparation() {
        return closeTimerRegistrationsAsync()
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(
                                        failure, serials.discardActivationPreparation()))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> closeTimersAsync() {
        return closeTimerRegistrationsAsync()
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(failure, serials.closeAsync()))
                .thenCompose(stage -> stage);
    }

    @Override
    public ZLinkHandlerInstanceOwner handlerInstances() {
        return handlerInstances;
    }

    void closeHandlerInstances() {
        handlerInstances.close();
    }

    private CompletionStage<Void> pendingTimerClose;

    private synchronized CompletionStage<Void> startTimerClosingAsync() {
        if (pendingTimerClose == null) {
            pendingTimerClose = closeTimerRegistrationsAsync();
        }
        return pendingTimerClose;
    }

    CompletionStage<Void> detachResourcesAsync() {
        if (execution != null) execution.close();
        Throwable backendFailure = null;
        try {
            backendSpot.close();
        } catch (Throwable failure) {
            backendFailure = failure;
        } finally {
            // Start timer shutdown without waiting for active timer handlers (§5.1).
            startTimerClosingAsync();
        }
        return backendFailure == null
                ? CompletableFuture.completedFuture(null)
                : CompletableFuture.failedFuture(backendFailure);
    }

    CompletionStage<Void> closeSerialsAsync() {
        return startTimerClosingAsync()
                .handle(
                        (ignored, timerFailure) -> {
                            Throwable firstFailure = timerFailure;
                            try {
                                closeHandlerInstances();
                            } catch (Throwable handlerFailure) {
                                if (firstFailure == null) firstFailure = handlerFailure;
                                else firstFailure.addSuppressed(handlerFailure);
                            }
                            return SpotActivationBase.finishCleanup(
                                    firstFailure, serials.discardActivationPreparation());
                        })
                .thenCompose(stage -> stage)
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(failure, serials.closeAsync()))
                .thenCompose(stage -> stage);
    }

    CompletionStage<Void> closeResourcesAsync() {
        if (execution != null) execution.close();
        return closeTimerRegistrationsAsync()
                .whenComplete(
                        (ignored, failure) -> {
                            try {
                                closeHandlerInstances();
                            } finally {
                                backendSpot.close();
                            }
                        })
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(
                                        failure, serials.discardActivationPreparation()))
                .thenCompose(stage -> stage)
                .handle(
                        (ignored, failure) ->
                                SpotActivationBase.finishCleanup(failure, serials.closeAsync()))
                .thenCompose(stage -> stage);
    }

    void sealTimerAdmission() {
        timers.freeze();
        actorTimers.values().forEach(ZLinkSpotTimerRegistry::freeze);
    }

    byte[] freezeTimerRelocationEnvelope() {
        var frozen = timers.freeze();
        return executionMode == ZLinkUserSpotExecutionMode.PER_ACTOR
                ? ZLinkSpotTimerRelocationEnvelope.encodeCanonical(List.of())
                : ZLinkSpotTimerRelocationEnvelope.encode(frozen);
    }

    void resumeTimersAfterRelocationAbort() {
        timers.resume();
    }

    void restoreTimerRelocationEnvelope(byte[] envelope) {
        ClassLoader loader = spot.getClass().getClassLoader();
        timers.restore(
                ZLinkSpotTimerRelocationEnvelope.decode(
                        envelope, name -> loadTimerHandler(loader, name)));
    }

    void stageTimerRelocationEnvelope(byte[] envelope) {
        ClassLoader loader = spot.getClass().getClassLoader();
        timers.stageRestore(
                ZLinkSpotTimerRelocationEnvelope.decode(
                        envelope, name -> loadTimerHandler(loader, name)));
    }

    <T> CompletionStage<T> prepareRelocationTarget(Supplier<CompletionStage<T>> operation) {
        return serials.prepareRelocationTarget(() -> runLifecycleExecution(operation));
    }

    CompletionStage<ZLinkQueuedWireRecord.Seal> relocationPreparationSeal() {
        return serials.relocationPreparationSeal();
    }

    CompletionStage<Void> releaseRelocationPreparation() {
        return serials.releaseRelocationPreparation();
    }

    <T> CompletionStage<T> runTimerRelocationInitialization(
            Supplier<CompletionStage<T>> operation) {
        return timers.runRelocationInitialization(operation);
    }

    void publishStagedTimerRelocation() {
        timers.publishStagedRestore();
    }

    byte[] freezeActorTimerRelocationEnvelope(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.get(actorId);
        return ZLinkSpotTimerRelocationEnvelope.encode(
                registry == null
                        ? new ZLinkSpotTimerRegistry.FrozenTimers(List.of())
                        : registry.freeze());
    }

    void resumeActorTimersAfterRelocationAbort(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.get(actorId);
        if (registry != null) {
            registry.resume();
        }
    }

    void stageActorTimerRelocationEnvelope(String actorId, byte[] envelope) {
        actorTimer(actorId)
                .stageRestore(
                        ZLinkSpotTimerRelocationEnvelope.decode(
                                envelope,
                                name -> loadTimerHandler(spot.getClass().getClassLoader(), name)));
    }

    void publishStagedActorTimerRelocation(String actorId) {
        actorTimer(actorId).publishStagedRestore();
    }

    void closeActorTimers(String actorId) {
        ZLinkSpotTimerRegistry registry = actorTimers.remove(actorId);
        if (registry != null) {
            registry.close();
        }
    }

    @Override
    public CompletionStage<Void> enqueueDispatch(Supplier<CompletionStage<Void>> operation) {
        return serials.executeSpot(
                () -> {
                    CompletionStage<Void> stage =
                            runApplicationExecution(
                                    null, serials.usesSharedExecutionGate(), operation);
                    return stage;
                });
    }

    @Override
    public CompletionStage<Void> enqueueInfrastructureDispatch(
            Supplier<CompletionStage<Void>> operation) {
        Objects.requireNonNull(operation, "operation");
        return serials.executeInfrastructure(operation);
    }

    @Override
    public CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Objects.requireNonNull(actorId, "actorId");
        return host.enqueueActorDispatch(
                serials,
                actorId,
                () -> runActorApplication(actorId, serials.usesSharedExecutionGate(), operation),
                release,
                admission,
                header,
                payload);
    }

    @Override
    public CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        Objects.requireNonNull(actorId, "actorId");
        Objects.requireNonNull(acceptedJournalRecord, "acceptedJournalRecord");
        Objects.requireNonNull(relocationRelease, "relocationRelease");
        return host.enqueueActorDispatch(
                serials,
                actorId,
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                () -> runActorApplication(actorId, serials.usesSharedExecutionGate(), operation),
                relocationRelease,
                admission,
                header,
                payload);
    }

    private CompletionStage<Void> runActorApplication(
            String actorId, boolean yieldAllowed, Supplier<CompletionStage<Void>> operation) {
        CompletionStage<Void> stage;
        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterActorDispatch(actorId)) {
            stage = runApplicationExecution(actorId, yieldAllowed, operation);
        } catch (RuntimeException failure) {
            stage = CompletableFuture.failedFuture(failure);
        }
        return stage;
    }

    CompletionStage<Void> enqueueAcceptedDispatch(
            WireRecord acceptedJournalRecord,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return serials.executeAcceptedSpot(
                acceptedJournalRecord,
                yieldAllowed -> runApplicationExecution(null, yieldAllowed, operation),
                relocationRelease);
    }

    CompletionStage<Void> enqueueAcceptedDispatch(
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease) {
        return enqueueAcceptedDispatch(
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                operation,
                relocationRelease,
                null);
    }

    CompletionStage<Void> enqueueAcceptedDispatch(
            Supplier<WireRecord> acceptedJournalRecord,
            long acceptedJournalRecordSizeHint,
            Supplier<CompletionStage<Void>> operation,
            Runnable relocationRelease,
            CompletableFuture<Void> admission) {
        return serials.executeAcceptedSpotLazyRecord(
                acceptedJournalRecord,
                acceptedJournalRecordSizeHint,
                ZLinkConfirmedReplay.wrap(
                        operation,
                        replay ->
                                () ->
                                        runApplicationExecution(
                                                null, serials.usesSharedExecutionGate(), replay)),
                relocationRelease,
                admission);
    }

    <T> CompletionStage<T> prepareActivation(Supplier<CompletionStage<T>> operation) {
        return serials.prepareActivation(() -> runLifecycleExecution(operation));
    }

    CompletionStage<Void> finishActivationPreparation() {
        return serials.finishActivationPreparation();
    }

    CompletionStage<Void> continueActivationPreparation(Supplier<CompletionStage<Void>> operation) {
        return serials.continueActivationPreparation(() -> runLifecycleExecution(operation));
    }

    @Override
    public CompletionStage<Void> enqueueLifecycle(Supplier<CompletionStage<Void>> operation) {
        return serials.executeLifecycle(() -> runLifecycleExecution(operation));
    }

    CompletionStage<Void> runClosing(Supplier<CompletionStage<Void>> operation) {
        return serials.executeClosing(() -> runLifecycleExecution(operation));
    }

    @Override
    public CompletionStage<Void> postLifecycle(Supplier<CompletionStage<Void>> operation) {
        return serials.requestLifecycle(() -> runLifecycleExecution(operation));
    }

    CompletionStage<Void> enqueueJoinLifecycle(Supplier<CompletionStage<Void>> operation) {
        return serials.enqueueSpotLifecycleAdmission(
                () -> {
                    if (closeCommitted.getAsBoolean()) {
                        return CompletableFuture.failedFuture(
                                ZLinkFrameworkErrorOrigin.closingSpot());
                    }
                    return runLifecycleExecution(operation);
                });
    }

    void bindCloseAdmission(java.util.function.BooleanSupplier committed) {
        closeCommitted = Objects.requireNonNull(committed, "committed");
    }

    CompletionStage<Boolean> enqueueClose(Supplier<CompletionStage<Boolean>> operation) {
        CompletableFuture<Boolean> result = new CompletableFuture<>();
        CompletableFuture<Boolean> current = closeRegistration.compareAndExchange(null, result);
        if (current != null) return current.copy();

        try {
            serials.enqueueClose(
                            () ->
                                    runLifecycleExecution(
                                            () ->
                                                    operation
                                                            .get()
                                                            .thenAccept(
                                                                    closed ->
                                                                            finishClose(
                                                                                    result, closed,
                                                                                    null))),
                            closeCommitted)
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure != null) finishClose(result, null, failure);
                            });
        } catch (RuntimeException failure) {
            finishClose(result, null, failure);
        }
        return result.copy();
    }

    CompletableFuture<Boolean> registeredClose() {
        return closeRegistration.get();
    }

    private void finishClose(CompletableFuture<Boolean> result, Boolean closed, Throwable failure) {
        // Release before completing the future so a callback can submit the next Close.
        if (!closeRegistration.compareAndSet(result, null)) return;
        if (failure == null) result.complete(closed);
        else result.completeExceptionally(failure);
    }

    CompletionStage<Void> commitClose() {
        return serials.commitClose();
    }

    @Override
    public boolean usesSharedExecutionGate() {
        return serials.usesSharedExecutionGate();
    }

    void collectRunning(java.util.List<String> items) {
        serials.collectRunning(items, spotId());
    }

    CompletionStage<Void> awaitAllLanes(ZLinkSerialExecutionQueue.Quiescence spotScope) {
        return serials.awaitAllLanes(spotScope);
    }

    void sealClosingAdmission() {
        serials.sealClosingAdmission();
    }

    CompletionStage<Void> admitIngress(Supplier<CompletionStage<Void>> admission) {
        return serials.admitIngress(admission);
    }

    CompletionStage<Void> admitActorIngress(Supplier<CompletionStage<Void>> admission) {
        return serials.admitActorIngress(admission);
    }

    boolean tryEnqueueSpotLazyRecord(
            Supplier<WireRecord> record,
            Supplier<CompletionStage<Void>> operation,
            Runnable release) {
        return serials.tryEnqueueSpotLazyRecord(
                record,
                () -> runApplicationExecution(null, serials.usesSharedExecutionGate(), operation),
                release);
    }

    CompletionStage<Map<String, ZLinkSerialExecutionQueue>> relocationLanesAsync(
            List<String> participantActorIds) {
        return serials.relocationLanesAsync(participantActorIds);
    }

    CompletionStage<CompletableFuture<Void>> timerTurns() {
        return serials.timerTurns();
    }

    CompletionStage<Void> resumeTimerQueues() {
        return serials.resumeTimerQueues();
    }

    Optional<ZLinkSerialExecutionQueue.ActiveTurnSealHandle> captureSpotActiveTurnSealHandle() {
        return serials.captureSpotActiveTurnSealHandle();
    }

    ZLinkSerialExecutionQueue actorRelocationLane(String actorId) {
        return serials.actorRelocationLane(actorId);
    }

    ZLinkActorDispatchTarget actorDispatchTarget() {
        return serials;
    }

    ZLinkUserSpotRelocationBarrier relocationBarrier(ZLinkActorSessionCoordinator actors) {
        return inRelocationStateLane(
                () -> {
                    if (relocationBarrier == null) {
                        relocationBarrier =
                                new ZLinkUserSpotRelocationBarrier(
                                        this, actors, host.telemetryHost());
                    }
                    return relocationBarrier;
                });
    }

    <T> CompletionStage<T> runLifecycleExecution(Supplier<CompletionStage<T>> operation) {
        var execution =
                new systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .ApplicationExecution(
                        spotId(),
                        null,
                        serials.usesSharedExecutionGate(),
                        lifecycleYieldAllowed(),
                        relocationReadyAllowed(),
                        candidate -> host.isActorMember(spotId(), candidate));
        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterApplicationExecution(execution)) {
            CompletionStage<T> stage = Objects.requireNonNull(operation.get(), "operation result");
            return stage;
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    CompletionStage<Optional<ZLinkQueuedWireRecord.Seal>> trySealRelocation() {
        return serials.trySealRelocation();
    }

    CompletionStage<Boolean> abortRelocation(ZLinkQueuedWireRecord.Seal seal) {
        return abortRelocation(seal, () -> {});
    }

    CompletionStage<Boolean> abortRelocation(
            ZLinkQueuedWireRecord.Seal seal, Runnable beforeDispatch) {
        return serials.abortRelocation(seal, beforeDispatch);
    }

    CompletionStage<Optional<List<ZLinkQueuedWireRecord>>> commitRelocation(
            ZLinkQueuedWireRecord.Seal seal) {
        return serials.commitRelocation(seal);
    }

    @Override
    public <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
        rejectAfterRelocationReady("runCpuWorker");
        Objects.requireNonNull(work, "work");
        return new DefaultZLinkWorkerCall<>(workerPool, work, workers);
    }

    @Override
    public <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
        rejectAfterRelocationReady("runIoWorker");
        Objects.requireNonNull(work, "work");
        return new DefaultZLinkIoWorkerCall<>(workerPool, work, workers);
    }

    ZLinkUserSpotExecutionMode executionMode() {
        return executionMode;
    }

    ZLinkSpotRelocationCoordinationMode relocationCoordinationMode() {
        return relocationCoordinationMode;
    }

    CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>> awaitRelocationReadySignal(
            Supplier<CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>>> claim,
            CompletionStage<?> cancellationSignal) {
        Objects.requireNonNull(claim, "claim");
        Objects.requireNonNull(cancellationSignal, "cancellationSignal");
        if (relocationCoordinationMode != ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED
                || executionMode != ZLinkUserSpotExecutionMode.SPOT_WIDE
                || instanceSpot) {
            return CompletableFuture.failedFuture(
                    invalidRelocationReady("application-signaled relocation is not configured"));
        }
        RelocationReadyWaiter waiter = new RelocationReadyWaiter(claim, cancellationSignal);
        return relocationStateLane
                .runAsync(
                        () -> {
                            if (relocationReadyWaiter != null) {
                                return CompletableFuture
                                        .<Optional<ZLinkUserSpotRelocationBarrier.Seal>>
                                                failedFuture(
                                                        new IllegalStateException(
                                                                "a relocation readiness waiter is already active"));
                            }
                            if (cancellationSignal.toCompletableFuture().isDone()) {
                                return CompletableFuture.completedFuture(
                                        Optional.<ZLinkUserSpotRelocationBarrier.Seal>empty());
                            }
                            relocationReadyWaiter = waiter;
                            return waiter.result;
                        })
                .thenCompose(
                        result -> {
                            if (result != waiter.result) return result;
                            CompletableFuture<?> listener =
                                    cancellationSignal
                                            .whenComplete(
                                                    (ignored, failure) -> {
                                                        try {
                                                            relocationStateLane
                                                                    .runAsync(
                                                                            () -> {
                                                                                if (relocationReadyWaiter
                                                                                        == waiter) {
                                                                                    relocationReadyWaiter =
                                                                                            null;
                                                                                    waiter.result
                                                                                            .complete(
                                                                                                    Optional
                                                                                                            .empty());
                                                                                }
                                                                                return null;
                                                                            })
                                                                    .whenComplete(
                                                                            (unused,
                                                                                    ownerFailure) -> {
                                                                                if (ownerFailure
                                                                                        != null)
                                                                                    waiter.result
                                                                                            .completeExceptionally(
                                                                                                    ownerFailure);
                                                                            });
                                                        } catch (RuntimeException ownerFailure) {
                                                            waiter.result.completeExceptionally(
                                                                    ownerFailure);
                                                        }
                                                    })
                                            .toCompletableFuture();
                            waiter.result.whenComplete(
                                    (ignored, failure) -> listener.cancel(false));
                            return waiter.result;
                        });
    }

    CompletionStage<Void> runRelocationReadyCompletion(ZLinkSpotRelocationReadyOutcome outcome) {
        return runRelocationReadyCompletion(outcome, null);
    }

    CompletionStage<Void> runRelocationReadyCompletion(
            ZLinkSpotRelocationReadyOutcome outcome,
            java.util.function.Consumer<Throwable> reportFailure) {
        if (relocationCoordinationMode != ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED)
            return CompletableFuture.completedFuture(null);
        return runLifecycleExecution(
                () -> {
                    CompletionStage<Void> callback =
                            systems.zlink.framework.runtime.handlers.ZLinkHandlerStages
                                    .fromStageSupplier(
                                            () ->
                                                    spot.onRelocationReadyCompleted(
                                                            new ZLinkSpotRelocationReadyCompletion(
                                                                    outcome)));
                    return reportFailure == null
                            ? callback
                            : callback.handle(
                                    (ignored, failure) -> {
                                        if (failure != null) reportFailure.accept(failure);
                                        return null;
                                    });
                });
    }

    private CompletionStage<Void> enqueueTimerDispatch(
            String timerName, Supplier<CompletionStage<Void>> operation) {
        return serials.executeTimer(
                timerName, yieldAllowed -> runApplicationExecution(null, yieldAllowed, operation));
    }

    private ZLinkSpotTimerRegistry actorTimer(String actorId) {
        return actorTimers.computeIfAbsent(
                actorId,
                key -> {
                    ZLinkSpotTimerRegistry timer =
                            host.createTimerRegistry(
                                    spotId(),
                                    handlerInstances,
                                    ZLinkSpotTimerRegistry.Dispatch.withExecution(
                                            () -> execution,
                                            (timerName, operation) ->
                                                    host.runActorTimerDispatch(
                                                            serials,
                                                            key,
                                                            () ->
                                                                    runApplicationExecution(
                                                                            key,
                                                                            serials
                                                                                    .usesSharedExecutionGate(),
                                                                            () ->
                                                                                    host
                                                                                            .runWithOutbound(
                                                                                                    outbound,
                                                                                                    operation)))));
                    if (spot != null) {
                        timer.setSpot(spot);
                    }
                    return timer;
                });
    }

    private boolean lifecycleYieldAllowed() {
        return lifecycleYieldAllowed(executionMode, instanceSpot);
    }

    private boolean relocationReadyAllowed() {
        return relocationReadyAllowed(executionMode, relocationCoordinationMode, instanceSpot);
    }

    static boolean lifecycleYieldAllowed(
            ZLinkUserSpotExecutionMode executionMode, boolean instanceSpot) {
        return instanceSpot || executionMode == ZLinkUserSpotExecutionMode.SPOT_WIDE;
    }

    static boolean relocationReadyAllowed(
            ZLinkUserSpotExecutionMode executionMode,
            ZLinkSpotRelocationCoordinationMode relocationCoordinationMode,
            boolean instanceSpot) {
        return !instanceSpot
                && executionMode == ZLinkUserSpotExecutionMode.SPOT_WIDE
                && relocationCoordinationMode
                        == ZLinkSpotRelocationCoordinationMode.APPLICATION_SIGNALED;
    }

    private CompletionStage<Void> runApplicationExecution(
            String actorId, boolean yieldAllowed, Supplier<CompletionStage<Void>> operation) {
        var execution =
                new systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .ApplicationExecution(
                        spotId(),
                        actorId,
                        serials.usesSharedExecutionGate(),
                        yieldAllowed,
                        relocationReadyAllowed(),
                        candidate -> host.isActorMember(spotId(), candidate));
        try (var ignored =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .enterApplicationExecution(execution)) {
            if (instanceSpot) {
                return Objects.requireNonNull(operation.get(), "operation result");
            }
            return systems.zlink.framework.runtime.actors.ZLinkDeferredActorJoinHandlerScope.run(
                    host.deferredActorJoinRuntimeScope(),
                    candidate -> host.isActorMember(spotId(), candidate),
                    operation);
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    void closeRegistration() {
        handlerCatalog.closeRegistration(
                (handlerTypes, subscriptions) ->
                        handlerLoader.load(
                                spot.getClass(), handlerTypes, subscriptions, this::addTimer));
    }

    void bindSubscriptions(ZLinkBackendSpot spot) {
        for (var subscription : handlerCatalog.subscriptions()) {
            spot.setSubscription(subscription.channelName(), subscription.topic());
        }
    }

    static Class<?> loadTimerHandler(ClassLoader loader, String name) {
        try {
            return Class.forName(name, false, loader);
        } catch (ClassNotFoundException error) {
            throw new ZLinkConfigurationException(
                    "timer handler is not available on the relocation target: " + name, error);
        }
    }

    private void deferRelocationReady() {
        var execution =
                systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .currentApplicationExecution();
        if (execution == null
                || !execution.relocationReadyAllowed()
                || !execution.spotId().equals(spotId())) {
            throw invalidRelocationReady(
                    "relocationReady().defer() is only valid in a SpotWide "
                            + "ApplicationSignaled User Spot turn");
        }
        if (!execution.tryDeferRelocationReady()) {
            throw invalidRelocationReady(
                    "relocationReady().defer() can be called once per Spot turn");
        }
        serials.enqueueSpotBarrierNext(this::reachRelocationReadyBoundary);
    }

    CompletionStage<Void> reachRelocationReadyBoundary() {
        CompletionStage<RelocationReadyWaiter> claim =
                relocationStateLane.tryRunNow(
                        () -> {
                            RelocationReadyWaiter current = relocationReadyWaiter;
                            relocationReadyWaiter = null;
                            return current;
                        });
        if (claim == null) {
            return ZLinkSerialExecutionQueue.yieldCurrent(relocationStateLane.runAsync(() -> null))
                    .thenCompose(ignored -> reachRelocationReadyBoundary());
        }
        return claim.thenCompose(this::claimRelocationReadyBoundary);
    }

    private CompletionStage<Void> claimRelocationReadyBoundary(RelocationReadyWaiter waiter) {
        if (waiter == null || waiter.cancellationSignal.toCompletableFuture().isDone()) {
            if (waiter != null) {
                waiter.result.complete(Optional.empty());
            }
            CompletionStage<Void> continued =
                    runRelocationReadyCompletion(ZLinkSpotRelocationReadyOutcome.CONTINUED);
            return continued;
        }
        CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>> claimed;
        try {
            claimed = Objects.requireNonNull(waiter.claim.get(), "relocation readiness claim");
        } catch (RuntimeException failure) {
            waiter.result.completeExceptionally(failure);
            return CompletableFuture.failedFuture(failure);
        }
        return ZLinkSerialExecutionQueue.yieldCurrent(claimed)
                .thenCompose(
                        result -> {
                            waiter.result.complete(result);
                            return result.isPresent()
                                    ? CompletableFuture.completedFuture(null)
                                    : runRelocationReadyCompletion(
                                            ZLinkSpotRelocationReadyOutcome.CONTINUED);
                        })
                .whenComplete(
                        (ignored, failure) -> {
                            if (failure != null) {
                                waiter.result.completeExceptionally(failure);
                            }
                        });
    }

    private static ZLinkFrameworkException invalidRelocationReady(String message) {
        return new ZLinkFrameworkException(ZLinkFrameworkErrorKind.INVALID_OPERATION, message);
    }

    private static void rejectAfterRelocationReady(String operation) {
        systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                .rejectAfterRelocationReady(operation);
    }

    private <T> T inRelocationStateLane(Supplier<T> work) {
        return relocationStateLane.awaitResult(work);
    }

    private static final class RelocationReadyWaiter {
        private final Supplier<CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>>>
                claim;
        private final CompletionStage<?> cancellationSignal;
        private final CompletableFuture<Optional<ZLinkUserSpotRelocationBarrier.Seal>> result =
                new CompletableFuture<>();

        RelocationReadyWaiter(
                Supplier<CompletionStage<Optional<ZLinkUserSpotRelocationBarrier.Seal>>> claim,
                CompletionStage<?> cancellationSignal) {
            this.claim = claim;
            this.cancellationSignal = cancellationSignal;
        }
    }
}
