package systems.zlink.framework.runtime.spots;

import systems.zlink.framework.locationprovider.ZLinkLocationStore;
import systems.zlink.framework.locationprovider.ZLinkStoreKey;
import systems.zlink.framework.locationprovider.ZLinkStoreReadResult;
import systems.zlink.framework.locationprovider.ZLinkStoreScanRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreScanResult;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteApplied;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteRequest;
import systems.zlink.framework.locationprovider.ZLinkStoreWriteResult;
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory;
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntime;
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalMeshNode;
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateFence;
import systems.zlink.framework.runtime.internal.locations.ZLinkAggregateRelocationCoordinatorTestAccess;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthoritySnapshot;
import systems.zlink.framework.runtime.internal.locations.ZLinkAuthorityStored;
import systems.zlink.framework.runtime.internal.locations.ZLinkLocationRepository;
import systems.zlink.framework.runtime.internal.locations.ZLinkProviderLocationRepository;
import systems.zlink.framework.runtime.locations.ZLinkAuthorityKeyCodec;
import systems.zlink.framework.testsupport.ZLinkHostServing;

import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.time.Duration;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.TimeUnit;
import java.util.function.BooleanSupplier;
import java.util.function.Function;
import java.util.function.Supplier;
import java.util.function.UnaryOperator;

/** A relocation between two hosts whose target commit and source reads a test orders by signal. */
final class ZLinkRelocatedWorkFixture {
    static final Duration WAIT = Duration.ofSeconds(20);

    private ZLinkRelocatedWorkFixture() {}

    static <T> T await(CompletionStage<T> stage) throws Exception {
        return stage.toCompletableFuture().get(WAIT.toSeconds(), TimeUnit.SECONDS);
    }

    /** Waits for the startup before it renews: a renewal without a lease claims one itself. */
    static void serve(ZLinkFrameworkRuntime host) throws Exception {
        await(ZLinkFrameworkRuntimeTestAccess.startupCompletion(host));
        await(ZLinkFrameworkRuntimeTestAccess.renewOwnerLeaseOnce(host));
        ZLinkHostServing.await(host);
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkFrameworkRuntimeTestAccess.Construction construction) {
        return start(options, construction, node -> node);
    }

    static ZLinkFrameworkRuntime start(
            DefaultZLinkFrameworkOptions options,
            ZLinkFrameworkRuntimeTestAccess.Construction construction,
            UnaryOperator<ZLinkInternalMeshNode> node) {
        return ZLinkFrameworkRuntimeTestAccess.startWithConstruction(
                options,
                ZLinkFrameworkRuntimeTestAccess.withMeshNodeDecorator(
                        new ZLinkJavaBackendAdapterFactory(), node),
                ZLinkHandlerActivator.reflection(),
                null,
                construction);
    }

    /** A mesh node whose peers stop being admitted after the supplied capture signal. */
    static ZLinkInternalMeshNode withoutAdmittedTargetsAfter(
            ZLinkInternalMeshNode node, BooleanSupplier unavailable) {
        return (ZLinkInternalMeshNode)
                Proxy.newProxyInstance(
                        ZLinkInternalMeshNode.class.getClassLoader(),
                        new Class<?>[] {ZLinkInternalMeshNode.class},
                        (proxy, method, arguments) ->
                                method.getName().equals("isCanonicalRelocationTargetAdmitted")
                                        ? !unavailable.getAsBoolean()
                                                && (boolean) invoke(node, method, arguments)
                                        : invoke(node, method, arguments));
    }

    static ZLinkUserSpotRetireRuntime settlements(ZLinkFrameworkRuntime host) {
        return (ZLinkUserSpotRetireRuntime) ZLinkFrameworkRuntimeTestAccess.spotRetire(host);
    }

    static Object invoke(Object target, Method method, Object[] arguments) throws Throwable {
        try {
            return method.invoke(target, arguments);
        } catch (InvocationTargetException failure) {
            throw failure.getCause();
        }
    }

    /** The target's commit of the moving object, held until {@link #release} completes. */
    static final class TargetCommit {
        final CompletableFuture<Void> reached = new CompletableFuture<>();
        final CompletableFuture<Void> release = new CompletableFuture<>();
        final CompletableFuture<Void> settled = new CompletableFuture<>();

        /** The target removed the Store record of a Spot relocation. */
        final CompletableFuture<Void> progressRemoved = new CompletableFuture<>();

        final CompletableFuture<Void> cleanupFailed = new CompletableFuture<>();
        final CompletableFuture<Void> spotNormalized = new CompletableFuture<>();
        final CompletableFuture<Void> markerStarted = new CompletableFuture<>();
        final CompletableFuture<Void> markerReply = new CompletableFuture<>();
        final CompletableFuture<Void> progressStarted = new CompletableFuture<>();
        final CompletableFuture<Void> progressReply = new CompletableFuture<>();
        volatile String heldMemberKey;
        ZLinkLocationRepository targetStore;
        private volatile ZLinkAggregateFence markerFence;
        String representativeKey;
        String failOnce;

        private final Runnable beforeCommit;

        TargetCommit(Runnable beforeCommit) {
            this.beforeCommit = beforeCommit;
        }

        ZLinkLocationRepository hold(ZLinkLocationRepository delegate) {
            targetStore = delegate;
            return (ZLinkLocationRepository)
                    Proxy.newProxyInstance(
                            ZLinkLocationRepository.class.getClassLoader(),
                            new Class<?>[] {ZLinkLocationRepository.class},
                            (proxy, method, arguments) -> {
                                String operation = method.getName();
                                if (operation.equals("commitAggregate")) {
                                    markerFence = (ZLinkAggregateFence) arguments[0];
                                    return commit(delegate, method, arguments);
                                }
                                if (ZLinkAggregateRelocationCoordinatorTestAccess
                                        .isStandaloneCommit(method, arguments)) {
                                    return commit(delegate, method, arguments);
                                }
                                if ("holdProgress".equals(failOnce)
                                        && operation.equals("removeAggregateProgress")) {
                                    progressStarted.complete(null);
                                    return progressReply.thenCompose(
                                            ignored -> invokeLater(delegate, method, arguments));
                                }
                                if ("holdMarker".equals(failOnce)
                                        && method.getName().equals("normalizeCommittedMarker")
                                        // PerActor members commit separately from the Spot shell.
                                        && arguments[1].equals(heldMemberKey)
                                        && !markerReply.isDone()) {
                                    if (cleanupFailed.complete(null)) {
                                        return CompletableFuture.failedFuture(
                                                new IllegalStateException("Store unavailable"));
                                    }
                                    markerStarted.complete(null);
                                    return markerReply.thenCompose(
                                            ignored -> invokeLater(delegate, method, arguments));
                                }
                                if (method.getName().equals(failOnce)
                                        && cleanupFailed.complete(null)) {
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("Store unavailable"));
                                }
                                Object result = invoke(delegate, method, arguments);
                                if (operation.equals("compareExchange")
                                        && arguments[0].equals(representativeKey)
                                        && settled.isDone()) {
                                    ((CompletionStage<?>) result).thenAccept(this::observeWrite);
                                }
                                if (operation.equals("removeAggregateProgress")
                                        && arguments[0].equals(markerFence)) {
                                    ((CompletionStage<?>) result)
                                            .thenAccept(
                                                    success -> {
                                                        if (Boolean.TRUE.equals(success)) {
                                                            progressRemoved.complete(null);
                                                        }
                                                    });
                                }
                                return result;
                            });
        }

        private void observeWrite(Object result) {
            if (result instanceof ZLinkAuthorityStored stored
                    && !stored.snapshot(representativeKey).relocationInProgress()) {
                spotNormalized.complete(null);
            }
        }

        private CompletionStage<?> invokeLater(
                ZLinkLocationRepository delegate, Method method, Object[] arguments) {
            try {
                return (CompletionStage<?>) invoke(delegate, method, arguments);
            } catch (Throwable failure) {
                return CompletableFuture.failedFuture(failure);
            }
        }

        private CompletionStage<?> commit(
                ZLinkLocationRepository delegate, Method method, Object[] arguments) {
            beforeCommit.run();
            reached.complete(null);
            return release.thenCompose(
                            ignored -> {
                                try {
                                    return (CompletionStage<?>) method.invoke(delegate, arguments);
                                } catch (ReflectiveOperationException failure) {
                                    return CompletableFuture.failedFuture(failure);
                                }
                            })
                    .whenComplete((ignored, failure) -> settled.complete(null));
        }
    }

    /** The source's view of the store: reads of the moving object can be held or refused. */
    static final class SourceStore implements ZLinkLocationStore {
        private final ZLinkLocationStore delegate;
        private final String object;
        private final CompletableFuture<Void> released = new CompletableFuture<>();
        private volatile Runnable afterWrite = () -> {};
        private volatile java.util.function.Function<ZLinkStoreWriteRequest, CompletionStage<Void>>
                afterObjectWrite = request -> CompletableFuture.completedFuture(null);
        private volatile Function<
                        Supplier<CompletionStage<ZLinkStoreReadResult>>,
                        CompletionStage<ZLinkStoreReadResult>>
                reads = Supplier::get;

        SourceStore(ZLinkLocationStore delegate, String object) {
            this.delegate = delegate;
            this.object = object;
        }

        CompletionStage<Void> observeReadySpot() {
            var ready = new CompletableFuture<Void>();
            var repository = new ZLinkProviderLocationRepository(delegate);
            String key = ZLinkAuthorityKeyCodec.spot(object);
            afterWrite =
                    () ->
                            repository
                                    .read(key, () -> false)
                                    .whenComplete(
                                            (value, failure) -> {
                                                if (failure != null) {
                                                    ready.completeExceptionally(failure);
                                                } else if (value
                                                                instanceof
                                                                ZLinkAuthoritySnapshot snapshot
                                                        && snapshot.steadyReady()
                                                        && !ready.isDone()) {
                                                    afterWrite = () -> {};
                                                    ready.complete(null);
                                                }
                                            });
            return ready;
        }

        CompletionStage<Void> holdNextObjectWrite(CompletionStage<Void> release) {
            var entered = new CompletableFuture<Void>();
            afterObjectWrite =
                    request -> {
                        if (request.mutations().stream()
                                        .anyMatch(
                                                mutation -> mutation.key().value().contains(object))
                                && entered.complete(null)) {
                            return release;
                        }
                        return CompletableFuture.completedFuture(null);
                    };
            return entered;
        }

        void holdReads() {
            reads = read -> released.thenCompose(ignored -> read.get());
        }

        /** Answers new reads and keeps the held ones. */
        void answerReads() {
            reads = Supplier::get;
        }

        void failReadsAfterTheNextWrite() {
            afterWrite =
                    () -> {
                        afterWrite = () -> {};
                        failReads();
                    };
        }

        void failReads() {
            reads =
                    read ->
                            CompletableFuture.failedFuture(
                                    new IllegalStateException("store is unreachable"));
        }

        void failHeldReads() {
            failReads();
            released.completeExceptionally(new IllegalStateException("store is unreachable"));
        }

        void releaseReads() {
            answerReads();
            released.complete(null);
        }

        @Override
        public CompletionStage<ZLinkStoreReadResult> read(
                ZLinkStoreKey key,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return key.value().contains(object)
                    ? reads.apply(() -> delegate.read(key, cancellation))
                    : delegate.read(key, cancellation);
        }

        @Override
        public CompletionStage<ZLinkStoreWriteResult> write(
                ZLinkStoreWriteRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            Runnable next = afterWrite;
            return delegate.write(request, cancellation)
                    .thenCompose(
                            result -> {
                                if (result instanceof ZLinkStoreWriteApplied) {
                                    next.run();
                                    return afterObjectWrite
                                            .apply(request)
                                            .thenApply(ignored -> result);
                                }
                                return CompletableFuture.completedFuture(result);
                            });
        }

        @Override
        public CompletionStage<ZLinkStoreScanResult> scan(
                ZLinkStoreScanRequest request,
                systems.zlink.framework.locationprovider.ZLinkStoreCancellation cancellation) {
            return delegate.scan(request, cancellation);
        }
    }
}
