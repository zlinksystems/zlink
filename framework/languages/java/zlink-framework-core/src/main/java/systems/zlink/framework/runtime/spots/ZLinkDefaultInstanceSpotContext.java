package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.execution.ZLinkExecutionLanePolicy;
import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.execution.ZLinkSpotCloseCallAccess;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerInstanceOwner;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.spots.ZLinkInstanceSpot;
import systems.zlink.framework.spots.ZLinkInstanceSpotContext;
import systems.zlink.framework.spots.ZLinkInstanceSpotHandlerRegistry;
import systems.zlink.framework.spots.ZLinkIoWorkerTask;
import systems.zlink.framework.spots.ZLinkSpotOutbound;
import systems.zlink.framework.spots.ZLinkTimer;
import systems.zlink.framework.spots.ZLinkTimerOptions;
import systems.zlink.framework.spots.ZLinkWorkerCall;
import systems.zlink.framework.spots.ZLinkWorkerTask;

import java.time.Duration;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Supplier;

final class DefaultInstanceSpotContext implements ZLinkInstanceSpotContext, SpotDispatchLine {
    @Override
    public void requireExecution() {
        ZLinkSpotCloseCallAccess.requireExecution(dispatchQueue, true);
    }

    @Override
    public CompletionStage<Void> enqueueLifecycle(Supplier<CompletionStage<Void>> operation) {
        return enqueueDispatch(operation);
    }

    final systems.zlink.framework.runtime.locations.ZLinkLocationRuntime.Execution execution;
    private final ZLinkSpotContextHost host;
    private final ZLinkWorkerPool workerPool;
    private final ZLinkSpotHandlerLoader handlerLoader;
    private final String meshName;
    private final RoutingId nodeRid;
    private final ZLinkBackendSpot backendSpot;
    private final long objectGeneration;
    private final DefaultSpotOutbound outbound;
    private final ZLinkHandlerInstanceOwner handlerInstances;
    private final ZLinkSerialExecutionQueue dispatchQueue;
    private final ZLinkSerialExecutionQueue infrastructureQueue;
    private final ZLinkSpotHandlerCatalog handlers =
            new ZLinkSpotHandlerCatalog(
                    "Instance Spot handler registration is only allowed while configure is"
                            + " running");
    private final ZLinkInstanceSpotHandlerRegistry publicHandlers =
            handlerType -> handlers.addHandler(handlerType);
    final ZLinkSpotTimerRegistry timers;
    private ZLinkInstanceSpot spot;
    private ZLinkInstanceSpotActivation activation;

    private volatile Runnable onCloseSubmittedForTest = () -> {};

    DefaultInstanceSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot) {
        this(host, workerPool, handlerLoader, meshName, nodeRid, backendSpot, null);
    }

    DefaultInstanceSpotContext(
            ZLinkSpotContextHost host,
            ZLinkWorkerPool workerPool,
            ZLinkSpotHandlerLoader handlerLoader,
            String meshName,
            RoutingId nodeRid,
            ZLinkBackendSpot backendSpot,
            ZLinkSerialExecutionQueue ownerQueue) {
        this.host = Objects.requireNonNull(host, "host");
        this.workerPool = Objects.requireNonNull(workerPool, "workerPool");
        this.handlerLoader = Objects.requireNonNull(handlerLoader, "handlerLoader");
        this.meshName = Objects.requireNonNull(meshName, "meshName");
        this.nodeRid = Objects.requireNonNull(nodeRid, "nodeRid");
        this.backendSpot = Objects.requireNonNull(backendSpot, "backendSpot");
        this.objectGeneration = backendSpot.lifecycleGeneration();
        this.dispatchQueue =
                ownerQueue == null
                        ? new ZLinkSerialExecutionQueue(
                                host.serialExecutor(), ZLinkExecutionLanePolicy.spot())
                        : ownerQueue;
        this.infrastructureQueue =
                new ZLinkSerialExecutionQueue(
                        host.infrastructureExecutor(), ZLinkExecutionLanePolicy.spot());
        this.handlerInstances = host.createHandlerInstances();
        this.outbound = host.createContextOutbound(backendSpot, nodeRid);
        execution = host.execution(this);
        this.timers =
                host.createTimerRegistry(
                        backendSpot.spotId(),
                        handlerInstances,
                        ZLinkSpotTimerRegistry.Dispatch.withExecution(
                                () -> execution,
                                (timerName, operation) ->
                                        enqueueDispatch(
                                                () -> host.runWithOutbound(outbound, operation))));
        ZLinkSpotCloseCallAccess.executionPolicy(dispatchQueue, execution);
        if (execution != null)
            execution.onResume(
                    () -> {
                        dispatchQueue.resumePending();
                        timers.resumePending();
                    });
    }

    void bind(ZLinkInstanceSpot value, ZLinkInstanceSpotActivation owner) {
        activation = Objects.requireNonNull(owner, "owner");
        spot = Objects.requireNonNull(value, "spot");
        timers.setSpot(value);
    }

    void closeRegistration(Class<?> spotType) {
        handlers.closeRegistration(
                (configured, subscriptions) ->
                        handlerLoader.load(
                                spotType,
                                configured,
                                subscriptions,
                                (name, period, handlerType, options) ->
                                        timers.add(name, period, handlerType, options)));
    }

    <T> CompletionStage<T> prepareActivation(Supplier<CompletionStage<T>> operation) {
        return dispatchQueue.prepareActivation(
                () -> runLifecycleExecution(() -> host.runWithOutbound(outbound, operation)));
    }

    CompletionStage<Void> openActivationPreparationAdmission() {
        return dispatchQueue.openActivationPreparationAdmission(
                message ->
                        message instanceof ZLinkBackendReceived received
                                && received.activationMessage().isPresent());
    }

    CompletionStage<Void> completeRecoveredPreparation(
            Throwable failure, Supplier<CompletionStage<Void>> discard) {
        return (failure == null && execution != null
                        ? execution.ready()
                        : CompletableFuture.<Void>completedFuture(null))
                .thenCompose(
                        ignored ->
                                dispatchQueue.completeActivationPreparation(
                                        null, failure, discard));
    }

    CompletionStage<Void> completeActivationRecovery(
            systems.zlink.framework.runtime.internal.service.ZLinkServiceM6BWireCodec
                            .InstanceSpotMessage
                    message,
            Throwable failure,
            Supplier<CompletionStage<Void>> discard) {
        return (failure == null && execution != null
                        ? execution.ready()
                        : CompletableFuture.<Void>completedFuture(null))
                .thenCompose(
                        ignored ->
                                dispatchQueue.completeActivationPreparation(
                                        candidate -> {
                                            if (!(candidate
                                                    instanceof ZLinkBackendReceived received))
                                                return false;
                                            return received.activationMessage()
                                                    .filter(
                                                            first ->
                                                                    first.operationHigh()
                                                                                    == message
                                                                                            .operationHigh()
                                                                            && first.operationLow()
                                                                                    == message
                                                                                            .operationLow()
                                                                            && first.sourceNodeRid()
                                                                                    .equals(
                                                                                            message
                                                                                                    .sourceNodeRid())
                                                                            && first
                                                                                            .sourceNodeGeneration()
                                                                                    == message
                                                                                            .sourceNodeGeneration())
                                                    .isPresent();
                                        },
                                        failure,
                                        discard));
    }

    ZLinkUserSpotRelocationBarrier relocationBarrier() {
        return new ZLinkUserSpotRelocationBarrier(this, host.telemetryHost());
    }

    <T> CompletionStage<T> prepareRelocationTarget(Supplier<CompletionStage<T>> operation) {
        return ZLinkSpotSerialExecutor.prepareRelocationTarget(
                dispatchQueue, () -> runLifecycleExecution(operation));
    }

    CompletionStage<Void> initializeRelocation(ZLinkInstanceSpot spot) {
        return dispatchQueue.continueActivationPreparation(
                () ->
                        runLifecycleExecution(
                                () -> timers.runRelocationInitialization(spot::onInitialize)));
    }

    void stageTimerRelocationEnvelope(byte[] envelope) {
        ClassLoader loader = spot.getClass().getClassLoader();
        timers.stageRestore(
                ZLinkSpotTimerRelocationEnvelope.decode(
                        envelope, name -> DefaultSpotContext.loadTimerHandler(loader, name)));
    }

    CompletionStage<Void> confirmReady() {
        return execution == null ? CompletableFuture.completedFuture(null) : execution.ready();
    }

    CompletionStage<Void> finishActivationPreparation() {
        return dispatchQueue.finishActivationPreparation();
    }

    /**
     * Runs {@code onClosing} of this already activated Instance Spot. Closing is cleanup of
     * accepted work, so it runs even after the owner admission deadline (Location runtime §5).
     */
    CompletionStage<Void> runClosing(Supplier<CompletionStage<Void>> operation) {
        sealTimerAdmission();
        //  Inside the Close turn every message not yet run is already behind the Close
        //  (Spot messaging §7 step 1); outside a turn the accepted turns drain first.
        if (dispatchQueue.isCurrent()) return runLifecycleExecution(operation);
        Supplier<CompletionStage<Void>> closing = () -> host.runWithOutbound(outbound, operation);
        // A seal holds closing until its unit ends. A relocated queue admits only cleanup.
        return awaitQuiescence()
                .thenCompose(ignored -> dispatchQueue.enqueuePreviouslyAccepted(closing))
                .exceptionallyCompose(
                        failure ->
                                SpotActivationBase.unwrapCompletion(failure)
                                                instanceof
                                                ZLinkSerialExecutionQueue.RelocatedOwnerException
                                        ? dispatchQueue.enqueueLifecycleBarrier(closing)
                                        : CompletableFuture.failedFuture(failure));
    }

    void sealTimerAdmission() {
        timers.freeze();
    }

    CompletionStage<Void> closeTimersAsync() {
        return timers.closeAsync();
    }

    void closeHandlerInstances() {
        handlerInstances.close();
    }

    void closeBackendSpot() {
        backendSpot.close();
    }

    CompletionStage<Void> closeResourcesAsync() {
        if (execution != null) execution.close();
        return closeTimersAsync()
                .whenComplete(
                        (ignored, failure) -> {
                            try {
                                closeHandlerInstances();
                            } finally {
                                closeBackendSpot();
                            }
                        });
    }

    CompletionStage<Void> awaitQuiescence() {
        return CompletableFuture.allOf(
                dispatchQueue.awaitQuiescence().toCompletableFuture(),
                infrastructureQueue.awaitQuiescence().toCompletableFuture());
    }

    boolean hasActiveTimers() {
        return timers.hasActiveTimers();
    }

    <T> CompletionStage<T> runLifecycleExecution(Supplier<CompletionStage<T>> operation) {
        var execution =
                new systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext
                        .ApplicationExecution(spotId(), null, true, true, false, ignored -> false);
        try (var ignored =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterApplicationExecution(
                                execution);
                var outboundScope =
                        systems.zlink.framework.runtime.internal.handlers
                                .ZLinkSuspendInvocationContext.enterSpotOutbound(outbound)) {
            return Objects.requireNonNull(operation.get(), "operation result");
        } catch (RuntimeException failure) {
            return CompletableFuture.failedFuture(failure);
        }
    }

    @Override
    public String meshName() {
        return meshName;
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
    public ZLinkInstanceSpotHandlerRegistry handlers() {
        return publicHandlers;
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
    public ZLinkSpotHandlerCatalog handlerCatalog() {
        return handlers;
    }

    @Override
    public ZLinkHandlerInstanceOwner handlerInstances() {
        return handlerInstances;
    }

    @Override
    public CompletionStage<Void> enqueueDispatch(Supplier<CompletionStage<Void>> operation) {
        return enqueueDispatch(operation, null);
    }

    CompletionStage<Void> enqueueDispatch(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> admission) {
        return dispatchQueue.enqueue(() -> runLifecycleExecution(operation), admission);
    }

    void sealClosingAdmission() {
        dispatchQueue.sealClosingAdmission();
    }

    ZLinkSerialExecutionQueue ownerQueue() {
        return dispatchQueue;
    }

    void retainClose(long ownerGeneration, ZLinkSpotCloseCoordinator coordinator) {
        host.retainClosingCoordinator(spotId(), objectGeneration(), ownerGeneration, coordinator);
    }

    void releaseClose(long ownerGeneration, ZLinkSpotCloseCoordinator coordinator) {
        host.releaseClosingCoordinator(spotId(), objectGeneration(), ownerGeneration, coordinator);
    }

    void setOnCloseSubmittedForTest(Runnable callback) {
        onCloseSubmittedForTest = callback;
    }

    CompletionStage<Void> enqueueClose(
            Supplier<CompletionStage<Void>> operation,
            java.util.function.Function<Object, CompletionStage<Void>> dispatch,
            java.util.function.BooleanSupplier committed) {
        onCloseSubmittedForTest.run();
        CompletionStage<Void> close =
                dispatchQueue.enqueueLifecycleTransition(
                        () -> runLifecycleExecution(operation),
                        dispatch,
                        committed,
                        DefaultInstanceSpotContext::hasInstanceIntent);
        return dispatchQueue.isCurrent() ? ZLinkSerialExecutionQueue.yieldCurrent(close) : close;
    }

    CompletionStage<Void> enqueueMessage(
            ZLinkBackendReceived received,
            Supplier<WireRecord> acceptedRecord,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission) {
        return ZLinkSpotCloseCallAccess.enqueueMessage(
                dispatchQueue,
                received,
                DefaultInstanceSpotContext::hasInstanceIntent,
                acceptedRecord,
                operation,
                received::close,
                admission);
    }

    private static boolean hasInstanceIntent(Object message) {
        return ((ZLinkBackendReceived) message).activationMessage().isPresent();
    }

    @Override
    public CompletionStage<Void> enqueueInfrastructureDispatch(
            Supplier<CompletionStage<Void>> operation) {
        Objects.requireNonNull(operation, "operation");
        return infrastructureQueue.enqueue(operation, null);
    }

    @Override
    public CompletionStage<Void> enqueueActorDispatch(
            String actorId,
            Supplier<CompletionStage<Void>> operation,
            Runnable release,
            CompletableFuture<Void> admission,
            ZLinkBackendActorReceived header,
            Message payload) {
        return CompletableFuture.failedFuture(
                new IllegalStateException("Instance Spot does not own Actor dispatch"));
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
        return CompletableFuture.failedFuture(
                new IllegalStateException("Instance Spot does not own Actor dispatch"));
    }

    @Override
    public <T> ZLinkWorkerCall<T> runCpuWorker(ZLinkWorkerTask<T> work) {
        return new DefaultZLinkWorkerCall<>(workerPool, Objects.requireNonNull(work, "work"));
    }

    @Override
    public <T> ZLinkWorkerCall<T> runIoWorker(ZLinkIoWorkerTask<T> work) {
        return new DefaultZLinkIoWorkerCall<>(workerPool, Objects.requireNonNull(work, "work"));
    }

    @Override
    public CompletionStage<Boolean> close() {
        ZLinkSpotCloseCallAccess.ensureAllowed(dispatchQueue);
        return activation.closeExplicit();
    }

    @Override
    public CompletionStage<ZLinkTimer> addTimer(
            String name, Duration period, Class<?> handlerType, ZLinkTimerOptions options) {
        return timers.add(name, period, handlerType, options);
    }
}
