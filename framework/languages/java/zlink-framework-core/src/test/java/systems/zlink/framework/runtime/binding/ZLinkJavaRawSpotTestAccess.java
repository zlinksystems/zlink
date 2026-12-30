package systems.zlink.framework.runtime.binding;

import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorJoinRequest;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendActorReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendReceived;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpot;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchHandler;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendSpotDispatchInfo;
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendTopicMessage;
import systems.zlink.framework.runtime.internal.backend.ZLinkInternalAsyncSpotDispatchHandler;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.BiFunction;
import java.util.function.Supplier;

public final class ZLinkJavaRawSpotTestAccess {
    private ZLinkJavaRawSpotTestAccess() {}

    public static AutoCloseable observeNextTopic(
            ZLinkBackendSpot spot, CompletableFuture<ZLinkBackendTopicMessage> observed) {
        var raw = (ZLinkJavaRawSpot) spot;
        ZLinkBackendSpotDispatchHandler original = raw.dispatchHandler;
        if (!(original instanceof ZLinkInternalAsyncSpotDispatchHandler async)) {
            throw new IllegalStateException("Spot dispatch handler is not asynchronous");
        }
        raw.onDispatchEvent(
                new ZLinkInternalAsyncSpotDispatchHandler() {
                    @Override
                    public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
                        return async.handleAsync(info);
                    }

                    @Override
                    public CompletionStage<Void> handleRoute(
                            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                        return async.handleRoute(received, admission);
                    }

                    @Override
                    public Boolean handleTopic(ZLinkBackendTopicMessage message) {
                        Boolean accepted = async.handleTopic(message);
                        if (Boolean.TRUE.equals(accepted)) observed.complete(message);
                        return accepted;
                    }

                    @Override
                    public CompletionStage<Void> handleJoin(ZLinkBackendActorJoinRequest request) {
                        return async.handleJoin(request);
                    }

                    @Override
                    public CompletionStage<Void> handleActor(
                            List<ZLinkBackendActorReceived> messages,
                            CompletableFuture<Void> requestAdmission) {
                        return async.handleActor(messages, requestAdmission);
                    }
                });
        return () -> raw.onDispatchEvent(original);
    }

    public static AutoCloseable rejectNextRouteOnce(
            ZLinkBackendSpot spot, Throwable rejection, AtomicBoolean fired) {
        return interceptNextRoute(
                spot,
                false,
                fired,
                (resume, admission) -> {
                    if (admission != null) admission.completeExceptionally(rejection);
                    return CompletableFuture.failedFuture(rejection);
                });
    }

    public static AutoCloseable holdNextRoute(
            ZLinkBackendSpot spot,
            boolean actor,
            CompletableFuture<Void> selected,
            CompletableFuture<Void> release) {
        return interceptNextRoute(
                spot,
                actor,
                new AtomicBoolean(),
                (resume, admission) -> {
                    selected.complete(null);
                    return release.thenCompose(ignored -> resume.get());
                });
    }

    private static AutoCloseable interceptNextRoute(
            ZLinkBackendSpot spot,
            boolean actor,
            AtomicBoolean fired,
            BiFunction<
                            Supplier<CompletionStage<Void>>,
                            CompletableFuture<Void>,
                            CompletionStage<Void>>
                    intercept) {
        var raw = (ZLinkJavaRawSpot) spot;
        ZLinkBackendSpotDispatchHandler original = raw.dispatchHandler;
        if (!(original instanceof ZLinkInternalAsyncSpotDispatchHandler async)) {
            throw new IllegalStateException("Spot dispatch handler is not asynchronous");
        }
        raw.onDispatchEvent(
                new ZLinkInternalAsyncSpotDispatchHandler() {
                    @Override
                    public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
                        return async.handleAsync(info);
                    }

                    @Override
                    public CompletionStage<Void> handleRoute(
                            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                        if (!actor && fired.compareAndSet(false, true)) {
                            raw.onDispatchEvent(original);
                            return intercept.apply(
                                    () -> async.handleRoute(received, admission), admission);
                        }
                        return async.handleRoute(received, admission);
                    }

                    @Override
                    public Boolean handleTopic(ZLinkBackendTopicMessage message) {
                        return async.handleTopic(message);
                    }

                    @Override
                    public CompletionStage<Void> handleJoin(ZLinkBackendActorJoinRequest request) {
                        return async.handleJoin(request);
                    }

                    @Override
                    public CompletionStage<Void> handleActor(
                            List<ZLinkBackendActorReceived> messages,
                            CompletableFuture<Void> requestAdmission) {
                        if (actor && fired.compareAndSet(false, true)) {
                            raw.onDispatchEvent(original);
                            return intercept.apply(
                                    () -> async.handleActor(messages, requestAdmission),
                                    requestAdmission);
                        }
                        return async.handleActor(messages, requestAdmission);
                    }
                });
        return () -> raw.onDispatchEvent(original);
    }

    public static AutoCloseable throwOnNextRouteOnce(
            ZLinkBackendSpot spot, RuntimeException failure, AtomicBoolean fired) {
        var raw = (ZLinkJavaRawSpot) spot;
        ZLinkBackendSpotDispatchHandler original = raw.dispatchHandler;
        if (!(original instanceof ZLinkInternalAsyncSpotDispatchHandler async)) {
            throw new IllegalStateException("Spot dispatch handler is not asynchronous");
        }
        raw.onDispatchEvent(
                new ZLinkInternalAsyncSpotDispatchHandler() {
                    @Override
                    public CompletionStage<Void> handleAsync(ZLinkBackendSpotDispatchInfo info) {
                        return async.handleAsync(info);
                    }

                    @Override
                    public CompletionStage<Void> handleRoute(
                            ZLinkBackendReceived received, CompletableFuture<Void> admission) {
                        if (fired.compareAndSet(false, true)) {
                            raw.onDispatchEvent(original);
                            throw failure;
                        }
                        return async.handleRoute(received, admission);
                    }

                    @Override
                    public Boolean handleTopic(ZLinkBackendTopicMessage message) {
                        return async.handleTopic(message);
                    }

                    @Override
                    public CompletionStage<Void> handleJoin(ZLinkBackendActorJoinRequest request) {
                        return async.handleJoin(request);
                    }

                    @Override
                    public CompletionStage<Void> handleActor(
                            List<ZLinkBackendActorReceived> messages,
                            CompletableFuture<Void> requestAdmission) {
                        return async.handleActor(messages, requestAdmission);
                    }
                });
        return () -> raw.onDispatchEvent(original);
    }

    public static CompletionStage<Void> enqueueRoute(
            ZLinkBackendSpot spot,
            ZLinkBackendReceived received,
            CompletableFuture<Void> admission) {
        return ((ZLinkJavaRawSpot) spot).enqueueRoute(received, admission);
    }
}
