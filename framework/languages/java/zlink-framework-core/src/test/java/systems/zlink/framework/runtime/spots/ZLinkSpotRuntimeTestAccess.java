package systems.zlink.framework.runtime.spots;

import systems.zlink.contracts.messaging.Message;
import systems.zlink.framework.ZLinkMessageSerializer;
import systems.zlink.framework.locations.ZLinkLocationOptions;
import systems.zlink.framework.runtime.actors.ZLinkActorRuntime;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.configuration.ZLinkFrameworkRegistration;
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendContext;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.relocation.ZLinkRelocationAdapterRegistry;
import systems.zlink.framework.runtime.internal.service.ZLinkInstanceActivationRequest;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceFrozenRecordCodec.WireRecord;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationIds;
import systems.zlink.framework.runtime.internal.service.ZLinkServiceOperationRegistry;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddress;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkInMemoryLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;
import systems.zlink.framework.runtime.mesh.MeshNodeRegistration;
import systems.zlink.framework.spots.ZLinkSpot;

import java.time.Clock;
import java.time.Duration;
import java.util.List;
import java.util.Map;
import java.util.Optional;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.function.Consumer;
import java.util.function.Predicate;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** Test-only access to package-owned spot runtime collaborators. */
public final class ZLinkSpotRuntimeTestAccess {
    public static java.util.concurrent.CompletionStage<Object> dispatchIncarnation(
            ZLinkActorRuntime actors, String actorId, Runnable retire) {
        var sessions = new ZLinkActorSessionCoordinator();
        sessions.actors = actors;
        return ZLinkSpotRuntime.dispatchSnapshot(
                        sessions,
                        actorId,
                        id -> {
                            retire.run();
                            return null;
                        },
                        () -> null)
                .thenApply(snapshot -> snapshot.incarnation());
    }

    private ZLinkSpotRuntimeTestAccess() {}

    public static void discardExecution(ZLinkSpot<?> spot) {
        ((DefaultSpotContext) spot.context()).execution.discard();
    }

    public static boolean hasLocalSpot(ZLinkSpotRuntime runtime, String spotId) {
        return runtime.activeUserSpotIds().contains(spotId)
                || runtime.instanceSpotActivations.containsKey(spotId);
    }

    /** Runs before each Instance Spot whose Ready is tracked is registered for its messages. */
    public static void beforeInstanceRegistration(ZLinkSpotRuntime runtime, Runnable callback) {
        runtime.setBeforeInstanceRegistrationForTest(callback);
    }

    public static ThreadPoolExecutor multicastExecutor(ZLinkSpotRuntime runtime) {
        return runtime.publishers.multicastExecutor;
    }

    public static ZLinkSpotRuntime withTimerCollaborators(
            ZLinkBackendAdapterProvider backendFactory,
            ZLinkBackendAdapterOptions adapterOptions,
            ZLinkFrameworkRegistration registration,
            ZLinkChannelRuntime channels,
            ZLinkBackendContext context,
            ZLinkMessageSerializer serializer,
            ZLinkHandlerActivator handlerFactory,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Map<String, ZLinkInternalMeshNode> meshNodes,
            ScheduledExecutorService timerExecutor,
            ThreadPoolExecutor multicastExecutor,
            Executor handlerExecutor,
            Supplier<ZLinkStateLane> timerStateLaneFactory,
            Clock activationClock) {
        return new ZLinkSpotRuntime(
                backendFactory,
                adapterOptions,
                registration,
                channels,
                context,
                serializer,
                handlerFactory,
                eventDispatcher,
                meshNodes,
                timerExecutor,
                multicastExecutor,
                handlerExecutor,
                timerStateLaneFactory,
                activationClock);
    }

    public static boolean actorQueuesEmpty(ZLinkSpotSerialExecutor executor) {
        return executor.actorQueues.isEmpty();
    }

    public static ZLinkDispatchErrorReporter dispatchErrors(ZLinkSpotRuntime runtime) {
        return runtime.dispatchErrors;
    }

    /** Runs the operation in a turn of the Entry Spot, like an Entry Spot handler. */
    public static CompletionStage<Void> dispatchEntrySpot(
            ZLinkSpotRuntime runtime, Supplier<CompletionStage<Void>> operation) {
        return runtime.entrySpotActivationFor(runtime.primaryNode().entrySpot().spotId())
                .context
                .enqueueDispatch(operation);
    }

    public static boolean hasActorTimerOwner(ZLinkSpot<?> spot, String actorId) {
        return ((DefaultSpotContext) spot.context()).actorTimers.containsKey(actorId);
    }

    public static int relocationStateMachineCount(Object retireRuntime) {
        return ((ZLinkUserSpotRetireRuntime) retireRuntime).stateMachines.size();
    }

    public static List<ZLinkCanonicalRelocationStateMachine> relocationStateMachines(
            Object retireRuntime) {
        return ((ZLinkUserSpotRetireRuntime) retireRuntime).stateMachines;
    }

    public static Object firstRelocationTargetEndpoint(Object retireRuntime) {
        return ((ZLinkUserSpotRetireRuntime) retireRuntime).stateMachines.getFirst().target;
    }

    public static Object firstRelocationStateMachine(Object retireRuntime) {
        return ((ZLinkUserSpotRetireRuntime) retireRuntime).stateMachines.getFirst();
    }

    public static ZLinkUserSpotRetireRuntime userSpotRetireRuntimeWithStateMachines(
            ZLinkSpotRuntime spots,
            ZLinkActorRuntime actors,
            List<MeshNodeRegistration> registrations,
            Map<String, ZLinkInternalMeshNode> nodes,
            ZLinkLocationRepository locations,
            ZLinkStoreLocationResolvers locationResolvers,
            ZLinkLocationRepository authorities,
            ZLinkLocationOptions options,
            ZLinkRelocationAdapterRegistry adapters,
            long applicationVersion,
            Optional<String> maintenanceWave,
            Duration sessionRelocationSealTimeout,
            Predicate<String> targetAdmissionSealed,
            List<?> stateMachines,
            UnaryOperator<ZLinkLocationRepository> authorityStoreDecorator,
            UnaryOperator<
                            java.util.function.BiFunction<
                                    Object,
                                    systems.zlink.framework.runtime.internal.locations
                                            .ZLinkStoreCancellation,
                                    CompletionStage<Void>>>
                    targetNormalizerDecorator,
            java.util.function.LongSupplier joinNanoTime,
            java.time.InstantSource joinClock,
            java.util.function.BiConsumer<Duration, Runnable> joinDelayScheduler) {
        return new ZLinkUserSpotRetireRuntime(
                spots,
                actors,
                registrations,
                nodes,
                locations,
                locationResolvers,
                authorities,
                options,
                adapters,
                applicationVersion,
                maintenanceWave,
                sessionRelocationSealTimeout,
                targetAdmissionSealed,
                stateMachines,
                authorityStoreDecorator,
                targetNormalizerDecorator,
                joinNanoTime,
                joinClock,
                joinDelayScheduler);
    }

    static ZLinkSpotRetireControl.TargetEndpoint unusedRelocationTarget() {
        return new ZLinkSpotRetireControl.TargetEndpoint() {
            @Override
            public CompletionStage<Void> stage(ZLinkSpotRetireControl.StageRequest request) {
                return CompletableFuture.failedFuture(unexpectedTargetCall());
            }

            @Override
            public ZLinkTargetRelocationReplies prepareCompletions(
                    ZLinkSpotRetireControl.StageRequest request,
                    List<WireRecord> verifiedBatch,
                    Consumer<Runnable> resubmit) {
                throw unexpectedTargetCall();
            }

            @Override
            public CompletionStage<Void> publish(
                    ZLinkSpotRetireControl.StageRequest request,
                    ZLinkTargetRelocationReplies completions) {
                return CompletableFuture.failedFuture(unexpectedTargetCall());
            }

            @Override
            public CompletionStage<Void> abort(ZLinkSpotRetireControl.StageRequest request) {
                return CompletableFuture.failedFuture(unexpectedTargetCall());
            }

            private AssertionError unexpectedTargetCall() {
                return new AssertionError("source must not act as target");
            }
        };
    }

    static ZLinkTargetRelocationReplies noAcceptedRelocationRequests(
            ZLinkSpotRetireControl.StageRequest request, Consumer<Runnable> resubmit) {
        var locations = new ZLinkInMemoryLocationRepository();
        return new ZLinkTargetRelocationReplies(
                request,
                new ZLinkAggregateRelocationCoordinator(locations, ignored -> true),
                locations,
                resubmit,
                List.of());
    }

    public static int targetAttemptCount(Object stateMachine) {
        return ((ZLinkCanonicalRelocationStateMachine) stateMachine).targets.size();
    }

    public static java.util.concurrent.CompletableFuture<Void> firstTargetAttemptTerminal(
            Object stateMachine) {
        return ((ZLinkCanonicalRelocationStateMachine) stateMachine)
                .targets
                .values()
                .iterator()
                .next()
                .terminal();
    }

    public static boolean hasTemporarySpotIngress(Object ingressHandler, String spotId) {
        return ((ZLinkUserSpotRetireTargetEndpoint) ingressHandler).hasTemporarySpotIngress(spotId);
    }

    public static Object aggregateCoordinator(Object ingressHandler) {
        return ((ZLinkUserSpotRetireTargetEndpoint) ingressHandler).coordinator;
    }

    public static CompletionStage<?> readInstanceSpotActivationTarget(
            ZLinkSpotRuntime runtime, ZLinkInstanceActivationRequest envelope) {
        return runtime.readInstanceSpotActivationTarget(envelope);
    }

    public static CompletionStage<?> reserveInstanceSpotTarget(
            ZLinkSpotRuntime runtime, ZLinkInstanceActivationRequest envelope) {
        return runtime.reserveInstanceSpotTarget(envelope);
    }

    public static CompletionStage<?> resolveInstanceType(
            ZLinkSpotRuntime runtime, String meshName, String requestedType) {
        return runtime.resolveInstanceType(meshName, requestedType);
    }

    public static CompletionStage<?> selectInstanceSpotTarget(
            ZLinkSpotRuntime runtime, String meshName, String stableType) {
        return runtime.selectInstanceSpotTarget(
                meshName, stableType, java.util.Optional.empty(), null);
    }

    public static Map<String, ZLinkInternalMeshNode> routeMeshNodesByName(
            ZLinkSpotRuntime runtime) {
        return runtime.routeMeshNodesByName;
    }

    public static Object userSpotOperationHandler(ZLinkSpotRuntime runtime, String meshName) {
        return runtime.userSpotOperationHandlers.get(meshName);
    }

    public static ZLinkLocationRepository authorityStore(Object operationHandler) {
        return ((ZLinkUserSpotOperationHandler) operationHandler).authorityStore;
    }

    public static CompletionStage<List<Message>> requestInstanceSpot(
            ZLinkFrameworkRuntime runtime,
            String spotId,
            String stableType,
            String meshName,
            Message payload,
            Optional<String> packetName,
            String contentType,
            Map<String, String> metadata,
            Duration timeout,
            SpotTransportAddress readyRoute,
            SpotTransportAddressResolver resolver,
            CompletableFuture<Void> requestAdmission) {
        var owner = ZLinkFrameworkRuntimeTestAccess.channels(runtime).spotRequestOperations();
        var operation =
                ZLinkServiceOperationRegistry.<List<Message>>prepareRequestOperation(
                        ZLinkServiceOperationIds.next());
        var calls = ZLinkFrameworkRuntimeTestAccess.spots(runtime).instanceSpotCalls();
        return owner.submit(
                operation,
                timeout,
                () ->
                        calls.request(
                                spotId,
                                stableType,
                                meshName,
                                payload,
                                packetName,
                                contentType,
                                metadata,
                                owner,
                                operation,
                                reply -> reply,
                                readyRoute,
                                resolver,
                                requestAdmission),
                Message::closeAll);
    }

    /** How many stages follow the Close of a User Spot that runs now. */
    public static int closeFollowers(ZLinkSpotRuntime spots, String spotId) {
        return spots.spotLifecycle().userSpotActivations().stream()
                .filter(activation -> activation.context.spotId().equals(spotId))
                .map(SpotActivationBase::existingCloseCoordinator)
                .mapToInt(close -> close.attempt.getNumberOfDependents())
                .sum();
    }

    public static systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission
            membershipAdmissions(ZLinkSpotRuntime runtime) {
        return runtime.membershipAdmissions();
    }

    public static systems.zlink.framework.runtime.mesh.ZLinkActivationAdmission
            instanceReincarnations(ZLinkSpotRuntime runtime) {
        return runtime.instanceReincarnations();
    }

    public static void onFinalInventoryRead(ZLinkSpotRuntime runtime, Runnable callback) {
        runtime.setFinalInventoryReadObserverForTest(callback);
    }

    public static boolean isPrewarmEmpty(Object spotRetire) {
        return spotRetire == null || ((ZLinkUserSpotRetireRuntime) spotRetire).isPrewarmEmpty();
    }

    public static java.util.concurrent.CompletionStage<Void> leaveActor(
            ZLinkSpotRuntime runtime, systems.zlink.framework.actors.ZLinkActor actor) {
        return runtime.leaveActor(actor, actor.context().spotId().orElse(null), false, null);
    }

    public static int pendingApplicationCount(ZLinkSpotRuntime runtime, String spotId) {
        ZLinkSpot<?> spot = runtime.spotFor(spotId);
        if (spot == null || !(spot.context() instanceof DefaultSpotContext context)) {
            return 0;
        }
        return systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess
                .pendingApplicationCount(context.serials.spotQueue);
    }

    public static boolean isCurrentSpotTurn(ZLinkSpotRuntime runtime, String spotId) {
        ZLinkSpot<?> spot = runtime.spotFor(spotId);
        if (spot == null || !(spot.context() instanceof DefaultSpotContext context)) {
            return false;
        }
        return context.serials.spotQueue.isCurrent();
    }

    public static Object activeSpotTurn(ZLinkSpotRuntime runtime, String spotId) {
        ZLinkSpot<?> spot = runtime.spotFor(spotId);
        if (spot == null || !(spot.context() instanceof DefaultSpotContext context)) {
            return null;
        }
        return systems.zlink.framework.execution.ZLinkSerialExecutionQueueTestAccess.activeRecord(
                context.serials.spotQueue);
    }

    public static systems.zlink.framework.execution.ZLinkSerialExecutionQueue spotQueue(
            ZLinkSpotRuntime runtime, String spotId) {
        ZLinkSpot<?> spot = runtime.spotFor(spotId);
        if (spot == null || !(spot.context() instanceof DefaultSpotContext context)) {
            return null;
        }
        return context.serials.spotQueue;
    }
}
