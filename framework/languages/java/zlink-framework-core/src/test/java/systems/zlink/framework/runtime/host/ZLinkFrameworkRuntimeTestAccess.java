package systems.zlink.framework.runtime.host;

import static org.junit.jupiter.api.Assertions.assertTrue;

import systems.zlink.framework.monitoring.ZLinkFrameworkRuntimeStatus;
import systems.zlink.framework.monitoring.ZLinkObservedStatus;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterProvider;
import systems.zlink.framework.runtime.internal.backend.ZLinkChannelBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.backend.ZLinkMeshBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkMonitoringBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkSpotBackendAdapter;
import systems.zlink.framework.runtime.internal.backend.ZLinkStreamBackendAdapter;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.monitoring.ZLinkRuntimeEventDispatcher;
import systems.zlink.framework.runtime.internal.spots.SpotTransportAddressResolver;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntime;
import systems.zlink.framework.runtime.locations.ZLinkLocationRuntimeTestAccess;
import systems.zlink.framework.runtime.locations.ZLinkRegisteredLocationStores;
import systems.zlink.framework.runtime.locations.ZLinkStoreLocationResolvers;

import java.time.Clock;
import java.time.Duration;
import java.util.Collections;
import java.util.IdentityHashMap;
import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.ExecutorService;
import java.util.concurrent.Flow;
import java.util.concurrent.ScheduledExecutorService;
import java.util.concurrent.ThreadPoolExecutor;
import java.util.concurrent.TimeUnit;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.LongSupplier;
import java.util.function.Supplier;

/** Test-only access to the package-owned runtime bootstrap. */
public final class ZLinkFrameworkRuntimeTestAccess {
    private ZLinkFrameworkRuntimeTestAccess() {}

    public static final class Construction {
        private java.util.function.Consumer<Runnable> callServicesPublication = Runnable::run;
        private java.util.function.LongSupplier joinNanoTime;
        private java.time.InstantSource joinClock;
        private java.util.function.BiConsumer<Duration, Runnable> joinDelayScheduler;

        public Construction callServicesPublication(java.util.function.Consumer<Runnable> value) {
            callServicesPublication = value;
            return this;
        }

        public Construction joinClock(
                java.util.function.LongSupplier nanoTime,
                java.time.InstantSource clock,
                java.util.function.BiConsumer<Duration, Runnable> delayScheduler) {
            joinNanoTime = nanoTime;
            joinClock = clock;
            channelRequestNanoTime = nanoTime;
            joinDelayScheduler = delayScheduler;
            return this;
        }

        private Supplier<ZLinkMeshDrainCoordinator> meshDrains;
        private ExecutorService channelInfrastructureExecutor;
        private LongSupplier channelRequestNanoTime;
        private SpotTransportAddressResolver channelSpotAddressResolver;
        private ZLinkLocationRuntime locationRuntime;
        private ZLinkRegisteredLocationStores locationStores;
        private Clock spotActivationClock;
        private ScheduledExecutorService spotTimerExecutor;
        private ThreadPoolExecutor spotMulticastExecutor;
        private Executor spotHandlerExecutor;
        private Supplier<ZLinkStateLane> spotTimerStateLaneFactory;
        private java.util.function.UnaryOperator<ZLinkLocationRepository>
                spotOperationAuthorityStore;
        private ZLinkLocationRepository spotLocationStore;
        private ZLinkLocationRuntime spotLocationRuntime;
        private ZLinkStoreLocationResolvers spotLocationResolvers;
        private List<?> relocationStateMachines;
        private java.util.function.UnaryOperator<ZLinkLocationRepository>
                aggregateRelocationAuthorityStoreDecorator;
        private java.util.function.UnaryOperator<
                        java.util.function.BiFunction<
                                Object,
                                systems.zlink.framework.runtime.internal.locations
                                        .ZLinkStoreCancellation,
                                CompletionStage<Void>>>
                targetNormalizerDecorator;

        public Construction meshDrains(Supplier<ZLinkMeshDrainCoordinator> value) {
            meshDrains = value;
            return this;
        }

        public Construction channelInfrastructureExecutor(ExecutorService value) {
            channelInfrastructureExecutor = value;
            return this;
        }

        public Construction channelRequestNanoTime(LongSupplier value) {
            channelRequestNanoTime = value;
            return this;
        }

        public Construction channelSpotAddressResolver(SpotTransportAddressResolver value) {
            channelSpotAddressResolver = value;
            return this;
        }

        public Construction locationRuntime(ZLinkLocationRuntime value) {
            locationRuntime = value;
            return this;
        }

        public Construction locationStores(ZLinkRegisteredLocationStores value) {
            locationStores = value;
            return this;
        }

        public Construction spotActivationClock(Clock value) {
            spotActivationClock = value;
            return this;
        }

        public Construction spotTimerExecutor(ScheduledExecutorService value) {
            spotTimerExecutor = value;
            return this;
        }

        public Construction spotMulticastExecutor(ThreadPoolExecutor value) {
            spotMulticastExecutor = value;
            return this;
        }

        public Construction spotHandlerExecutor(Executor value) {
            spotHandlerExecutor = value;
            return this;
        }

        public Construction spotTimerStateLaneFactory(Supplier<ZLinkStateLane> value) {
            spotTimerStateLaneFactory = value;
            return this;
        }

        public Construction spotOperationAuthorityStore(
                java.util.function.UnaryOperator<ZLinkLocationRepository> value) {
            spotOperationAuthorityStore = value;
            return this;
        }

        public Construction spotOperationAuthorityStore(ZLinkLocationRepository value) {
            spotOperationAuthorityStore = ignored -> value;
            return this;
        }

        public Construction spotLocationStore(ZLinkLocationRepository value) {
            spotLocationStore = value;
            return this;
        }

        /** A host writes everything through the repository that claimed its owner lease. */
        public Construction hostLocationStore(ZLinkLocationRepository value) {
            return spotLocationStore(value)
                    .locationStores(ZLinkRegisteredLocationStores.fromUnified(value));
        }

        public Construction spotLocationRuntime(ZLinkLocationRuntime value) {
            spotLocationRuntime = value;
            return this;
        }

        public Construction spotLocationResolvers(ZLinkStoreLocationResolvers value) {
            spotLocationResolvers = value;
            return this;
        }

        public Construction relocationStateMachines(List<?> value) {
            relocationStateMachines = value;
            return this;
        }

        public Construction aggregateRelocationAuthorityStoreDecorator(
                java.util.function.UnaryOperator<ZLinkLocationRepository> value) {
            aggregateRelocationAuthorityStoreDecorator = value;
            return this;
        }

        public Construction targetNormalizerDecorator(
                java.util.function.UnaryOperator<
                                java.util.function.BiFunction<
                                        Object,
                                        systems.zlink.framework.runtime.internal.locations
                                                .ZLinkStoreCancellation,
                                        CompletionStage<Void>>>
                        value) {
            targetNormalizerDecorator = value;
            return this;
        }

        private ZLinkFrameworkRuntimeConstruction toRuntimeConstruction() {
            return new ZLinkFrameworkRuntimeConstruction(
                    meshDrains,
                    channelInfrastructureExecutor,
                    channelSpotAddressResolver,
                    locationRuntime,
                    locationStores,
                    spotTimerExecutor,
                    spotMulticastExecutor,
                    spotHandlerExecutor,
                    spotTimerStateLaneFactory,
                    spotOperationAuthorityStore,
                    spotLocationStore,
                    spotLocationRuntime,
                    spotLocationResolvers,
                    relocationStateMachines,
                    aggregateRelocationAuthorityStoreDecorator,
                    targetNormalizerDecorator,
                    (backend,
                            context,
                            backendFactory,
                            adapterOptions,
                            registration,
                            serializer,
                            handlerFactory,
                            eventDispatcher,
                            infrastructureExecutor) ->
                            systems.zlink.framework.runtime.channels.ZLinkChannelRuntimeTestAccess
                                    .withInfrastructureExecutor(
                                            backend,
                                            context,
                                            backendFactory,
                                            adapterOptions,
                                            registration,
                                            serializer,
                                            handlerFactory,
                                            eventDispatcher,
                                            infrastructureExecutor,
                                            channelRequestNanoTime),
                    (backendFactory,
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
                            timerStateLaneFactory) ->
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .withTimerCollaborators(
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
                                            spotActivationClock),
                    (spots,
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
                            aggregateRelocationAuthorityStoreDecorator,
                            targetNormalizerDecorator,
                            joinNanoTime,
                            joinClock,
                            joinDelayScheduler) ->
                            systems.zlink.framework.runtime.spots.ZLinkSpotRuntimeTestAccess
                                    .userSpotRetireRuntimeWithStateMachines(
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
                                            aggregateRelocationAuthorityStoreDecorator,
                                            targetNormalizerDecorator,
                                            joinNanoTime,
                                            joinClock,
                                            joinDelayScheduler),
                    callServicesPublication,
                    joinNanoTime,
                    joinClock,
                    joinDelayScheduler);
        }
    }

    public static ZLinkFrameworkRuntime start(DefaultZLinkFrameworkOptions options) {
        return ZLinkFrameworkRuntime.startHost(
                options,
                new ZLinkJavaBackendAdapterFactory(),
                ZLinkHandlerActivator.reflection(),
                null);
    }

    public static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options, ZLinkBackendAdapterProvider backendProvider) {
        return ZLinkFrameworkRuntime.start(options, backendProvider);
    }

    public static ZLinkFrameworkRuntime startHost(
            DefaultZLinkFrameworkOptions options, ZLinkBackendAdapterProvider backendProvider) {
        return ZLinkFrameworkRuntime.startHost(
                options, backendProvider, ZLinkHandlerActivator.reflection(), null);
    }

    public static long stopDeadlineNanos(ZLinkFrameworkRuntime runtime) {
        return runtime.hostStop.deadline().monotonicTime();
    }

    public static ZLinkStoreLocationResolvers discovery(ZLinkFrameworkRuntime runtime) {
        return runtime.storeLocationResolvers;
    }

    public static CompletionStage<Void> startupCompletion(ZLinkFrameworkRuntime runtime) {
        return runtime.startupCompletion();
    }

    public static ZLinkFrameworkRuntimeState state(ZLinkFrameworkRuntime runtime) {
        return runtime.state();
    }

    public static void awaitServing(ZLinkFrameworkRuntime runtime, Duration timeout)
            throws Exception {
        var serving = new CompletableFuture<Void>();
        var subscription = new AtomicReference<Flow.Subscription>();
        runtime.observe()
                .subscribe(
                        new Flow.Subscriber<ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus>>() {
                            @Override
                            public void onSubscribe(Flow.Subscription value) {
                                subscription.set(value);
                                value.request(Long.MAX_VALUE);
                            }

                            @Override
                            public void onNext(
                                    ZLinkObservedStatus<ZLinkFrameworkRuntimeStatus> observed) {
                                if (observed.status().state()
                                        == ZLinkFrameworkRuntimeState.SERVING) {
                                    serving.complete(null);
                                }
                            }

                            @Override
                            public void onError(Throwable failure) {
                                serving.completeExceptionally(failure);
                            }

                            @Override
                            public void onComplete() {
                                serving.completeExceptionally(
                                        new IllegalStateException(
                                                "Runtime observation completed before Serving"));
                            }
                        });
        try {
            serving.get(timeout.toMillis(), TimeUnit.MILLISECONDS);
            assertTrue(runtime.isReady(), "Serving observation must match runtime readiness");
        } finally {
            var active = subscription.get();
            if (active != null) active.cancel();
        }
    }

    public static ZLinkChannelRuntime channels(ZLinkFrameworkRuntime runtime) {
        return runtime.channels();
    }

    public static systems.zlink.framework.runtime.spots.ZLinkSpotRuntime spots(
            ZLinkFrameworkRuntime runtime) {
        return runtime.spots();
    }

    public static systems.zlink.framework.runtime.actors.ZLinkActorRuntime actors(
            ZLinkFrameworkRuntime runtime) {
        return runtime.actors();
    }

    public static ZLinkInternalMeshNode meshNode(ZLinkFrameworkRuntime runtime, String mesh) {
        return runtime.meshNodes.nodesByName().get(mesh);
    }

    public static ZLinkMeshDrainCoordinator meshDrains(ZLinkFrameworkRuntime runtime) {
        return runtime.meshDrains;
    }

    public static ZLinkLocationRuntime locationRuntime(ZLinkFrameworkRuntime runtime) {
        return runtime.locationRuntime;
    }

    public static Object locationAutoConnectHost(ZLinkFrameworkRuntime runtime) {
        return runtime.locationAutoConnectHost;
    }

    public static Object spotRetire(ZLinkFrameworkRuntime runtime) {
        return runtime.spotRetire;
    }

    public static ZLinkStoreLocationResolvers storeLocationResolvers(
            ZLinkFrameworkRuntime runtime) {
        return runtime.storeLocationResolvers;
    }

    public static boolean ownerAdmissionOpen(ZLinkFrameworkRuntime runtime) {
        return runtime.ownerAdmissionOpen();
    }

    /** A failed store call precedes registration of its retry on the renewal path. */
    public static void awaitCleanupRetry(ZLinkFrameworkRuntime runtime, Duration timeout)
            throws Exception {
        var location = locationRuntime(runtime);
        long start = System.nanoTime();
        while (!ZLinkLocationRuntimeTestAccess.hasCleanupRetry(location)) {
            if (System.nanoTime() - start >= timeout.toNanos()) {
                throw new AssertionError("No committed cleanup registered for renewal");
            }
            TimeUnit.MILLISECONDS.sleep(1);
        }
    }

    /** Runs one owner lease renewal now; completes after any republication it triggers. */
    public static CompletionStage<Boolean> renewOwnerLeaseOnce(ZLinkFrameworkRuntime runtime) {
        return runtime.renewOwnerLeaseOnce();
    }

    /**
     * Brings a started fixed RID host to Serving. A host without a previous owner's descriptor has
     * no MeshNode §3.3 release wait; a claim that startup left open is finished by one renewal, not
     * by waiting for the renew interval. Returns the host, or closes it when it does not get to
     * Serving.
     */
    public static ZLinkFrameworkRuntime awaitServingByRenewal(ZLinkFrameworkRuntime runtime) {
        try {
            joinWithin(startupCompletion(runtime));
            if (!runtime.isReady()) {
                assertTrue(
                        joinWithin(renewOwnerLeaseOnce(runtime)), "Owner lease renewal must apply");
            }
            assertTrue(runtime.isReady(), "Fixed RID host must be Serving after one renewal");
            return runtime;
        } catch (RuntimeException | Error failure) {
            runtime.close();
            throw failure;
        }
    }

    private static <T> T joinWithin(CompletionStage<T> stage) {
        return stage.toCompletableFuture().copy().orTimeout(30, TimeUnit.SECONDS).join();
    }

    public static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendProvider,
            ZLinkHandlerActivator handlerActivator,
            ZLinkRuntimeEventDispatcher eventDispatcher) {
        return ZLinkFrameworkRuntime.start(
                options, backendProvider, handlerActivator, eventDispatcher);
    }

    public static ZLinkFrameworkRuntime startWithConstruction(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendProvider,
            ZLinkHandlerActivator handlerActivator,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Construction construction) {
        return ZLinkFrameworkRuntime.start(
                options,
                backendProvider,
                handlerActivator,
                eventDispatcher,
                construction.toRuntimeConstruction());
    }

    public static ZLinkFrameworkRuntime prepareWithConstruction(
            DefaultZLinkFrameworkOptions options, Construction construction) {
        return ZLinkFrameworkRuntime.prepareHost(
                options, null, construction.toRuntimeConstruction());
    }

    public static void startPreparedWithConstruction(
            ZLinkFrameworkRuntime runtime,
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backend,
            Construction construction) {
        ZLinkFrameworkRuntime.startPreparedHost(
                runtime,
                options,
                backend,
                ZLinkHandlerActivator.reflection(),
                construction.toRuntimeConstruction());
    }

    public static ZLinkFrameworkRuntime startHostWithConstruction(
            DefaultZLinkFrameworkOptions options,
            ZLinkBackendAdapterProvider backendProvider,
            ZLinkHandlerActivator handlerActivator,
            ZLinkRuntimeEventDispatcher eventDispatcher,
            Construction construction) {
        var runtime =
                startWithConstruction(
                        options, backendProvider, handlerActivator, eventDispatcher, construction);
        runtime.startupCompletion().toCompletableFuture().join();
        return runtime;
    }

    public static Duration meshCloseLinger(ZLinkFrameworkRuntime runtime) {
        return runtime.meshCloseLinger();
    }

    public static systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline
            replaceStopDeadline(
                    ZLinkFrameworkRuntime runtime,
                    systems.zlink.framework.runtime.internal.execution.ZLinkDrainDeadline
                            deadline) {
        return runtime.hostStop.deadline.getAndSet(deadline);
    }

    public static CompletionStage<?> forcedStopStarted(ZLinkFrameworkRuntime runtime) {
        return runtime.hostStop.forced();
    }

    public static void forceStopForTest(ZLinkFrameworkRuntime runtime) {
        runtime.hostStop.forced().complete(new IllegalStateException("forced stop test"));
    }

    /** The Java STREAM backend needs its own MeshNode type, so it receives the undecorated node. */
    public static ZLinkBackendAdapterProvider withMeshNodeDecorator(
            ZLinkBackendAdapterProvider delegate,
            java.util.function.UnaryOperator<ZLinkInternalMeshNode> decorator) {
        var undecorated =
                Collections.synchronizedMap(
                        new IdentityHashMap<ZLinkInternalMeshNode, ZLinkInternalMeshNode>());
        return new ZLinkBackendAdapterProvider() {
            @Override
            public ZLinkChannelBackendAdapter createChannelAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createChannelAdapter(options);
            }

            @Override
            public ZLinkSpotBackendAdapter createSpotAdapter(ZLinkBackendAdapterOptions options) {
                return delegate.createSpotAdapter(options);
            }

            @Override
            public ZLinkMeshBackendAdapter createMeshAdapter(ZLinkBackendAdapterOptions options) {
                ZLinkMeshBackendAdapter adapter = delegate.createMeshAdapter(options);
                return (context, meshName) -> {
                    var node = adapter.createMeshNode(context, meshName);
                    var decorated = decorator.apply(node);
                    undecorated.put(decorated, node);
                    return decorated;
                };
            }

            @Override
            public ZLinkStreamBackendAdapter createStreamAdapter(
                    ZLinkBackendAdapterOptions options) {
                ZLinkStreamBackendAdapter adapter = delegate.createStreamAdapter(options);
                return (context, meshNode) ->
                        adapter.createStreamSocket(
                                context, undecorated.getOrDefault(meshNode, meshNode));
            }

            @Override
            public ZLinkMonitoringBackendAdapter createMonitoringAdapter(
                    ZLinkBackendAdapterOptions options) {
                return delegate.createMonitoringAdapter(options);
            }
        };
    }
}
