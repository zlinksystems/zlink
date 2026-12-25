package systems.zlink.framework.runtime.internal.locations;

import static org.junit.jupiter.api.Assertions.assertInstanceOf;

import systems.zlink.framework.errors.ZLinkFrameworkErrorKind;
import systems.zlink.framework.errors.ZLinkFrameworkException;

import java.lang.reflect.InvocationHandler;
import java.lang.reflect.InvocationTargetException;
import java.lang.reflect.Method;
import java.lang.reflect.Proxy;
import java.util.List;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicInteger;
import java.util.function.IntConsumer;

public final class ZLinkAggregateRelocationCoordinatorTestAccess {
    private ZLinkAggregateRelocationCoordinatorTestAccess() {}

    public static ZLinkLocationRepository authorityStore(
            ZLinkAggregateRelocationCoordinator coordinator) {
        return coordinator.authorityStore;
    }

    public static ZLinkLocationRepository interceptingStore(
            ZLinkLocationRepository authorityStore) {
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        new InterceptingHandler(authorityStore));
    }

    public static ZLinkLocationRepository loseStandaloneCommitReplyAndRead(
            ZLinkLocationRepository delegate, CompletableFuture<Void> verificationReadFailed) {
        var loseNextRead = new AtomicBoolean();
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (isStandaloneCommit(method, args)) {
                                return delegate.compareExchange(
                                                (String) args[0],
                                                (ZLinkAuthorityExpectation) args[1],
                                                (ZLinkAuthorityNewOwner) args[2],
                                                (ZLinkStoreCancellation) args[3])
                                        .thenCompose(
                                                result -> {
                                                    assertInstanceOf(
                                                            ZLinkAuthorityStored.class, result);
                                                    loseNextRead.set(true);
                                                    return CompletableFuture.failedFuture(
                                                            new IllegalStateException(
                                                                    "commit reply lost"));
                                                });
                            }
                            if (method.getName().equals("read")
                                    && loseNextRead.compareAndSet(true, false)) {
                                verificationReadFailed.complete(null);
                                return CompletableFuture.failedFuture(
                                        new ZLinkFrameworkException(
                                                ZLinkFrameworkErrorKind.DATA_LOST,
                                                "commit verification read failed"));
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    public static ZLinkLocationRepository failStandaloneAbort(
            ZLinkLocationRepository delegate, int failures, IntConsumer onAbort) {
        var attempts = new AtomicInteger();
        return (ZLinkLocationRepository)
                Proxy.newProxyInstance(
                        ZLinkLocationRepository.class.getClassLoader(),
                        new Class<?>[] {ZLinkLocationRepository.class},
                        (proxy, method, args) -> {
                            if (isStandaloneAbort(method, args)) {
                                int attempt = attempts.incrementAndGet();
                                onAbort.accept(attempt);
                                if (attempt <= failures) {
                                    return CompletableFuture.failedFuture(
                                            new IllegalStateException("abort CAS unavailable"));
                                }
                            }
                            try {
                                return method.invoke(delegate, args);
                            } catch (InvocationTargetException failure) {
                                throw failure.getCause();
                            }
                        });
    }

    public static boolean isStandalonePrepare(Method method, Object[] args) {
        return method.getName().equals("compareExchange")
                && args[2] instanceof ZLinkAuthorityPut put
                && put.relocation() != null
                && put.relocation().prepared();
    }

    public static boolean isStandaloneCommit(Method method, Object[] args) {
        return method.getName().equals("compareExchange")
                && args[2] instanceof ZLinkAuthorityNewOwner;
    }

    public static boolean isStandaloneAbort(Method method, Object[] args) {
        return method.getName().equals("compareExchange")
                && args[2] instanceof ZLinkAuthorityPut put
                && put.relocation() != null
                && put.relocation().aborted();
    }

    public static void interceptStandaloneCommit(
            ZLinkAggregateRelocationCoordinator coordinator, CommitInterceptor interceptor) {
        handler(coordinator).standaloneCommit = Objects.requireNonNull(interceptor, "interceptor");
    }

    public static void interceptPrepare(
            ZLinkAggregateRelocationCoordinator coordinator,
            java.util.function.Supplier<CompletionStage<ZLinkAggregatePrepareResult>> prepare) {
        handler(coordinator).prepare = Objects.requireNonNull(prepare, "prepare");
    }

    /** Holds the target's prepare: its Spot is restored and the cutover has not arrived. */
    public static void holdPrepare(
            ZLinkAggregateRelocationCoordinator coordinator,
            Runnable entered,
            CompletionStage<Void> release) {
        handler(coordinator).prepareHold = new PrepareHold(entered, release);
    }

    public static void interceptCommit(
            ZLinkAggregateRelocationCoordinator coordinator,
            AggregateCommitInterceptor interceptor) {
        handler(coordinator).commit = Objects.requireNonNull(interceptor, "interceptor");
    }

    public static void interceptRead(
            ZLinkAggregateRelocationCoordinator coordinator, ReadInterceptor interceptor) {
        handler(coordinator).read = Objects.requireNonNull(interceptor, "interceptor");
    }

    private static InterceptingHandler handler(ZLinkAggregateRelocationCoordinator coordinator) {
        return (InterceptingHandler) Proxy.getInvocationHandler(coordinator.authorityStore);
    }

    @FunctionalInterface
    public interface CommitInterceptor {
        CompletionStage<ZLinkAuthorityWriteResult> apply(
                ZLinkLocationRepository repository,
                String key,
                ZLinkAuthorityExpectation expected,
                ZLinkAuthorityNewOwner move,
                ZLinkStoreCancellation cancellation);
    }

    @FunctionalInterface
    public interface AggregateCommitInterceptor {
        CompletionStage<ZLinkAggregateCommitResult> commit(
                java.util.function.Supplier<CompletionStage<ZLinkAggregateCommitResult>> submit);
    }

    @FunctionalInterface
    public interface ReadInterceptor {
        CompletionStage<ZLinkAuthorityReadResult> read(
                ZLinkLocationRepository repository,
                String key,
                ZLinkStoreCancellation cancellation);
    }

    private record PrepareHold(Runnable entered, CompletionStage<Void> release) {}

    private static final class InterceptingHandler implements InvocationHandler {
        private final ZLinkLocationRepository delegate;
        private volatile CommitInterceptor standaloneCommit;
        private volatile AggregateCommitInterceptor commit;
        private volatile java.util.function.Supplier<CompletionStage<ZLinkAggregatePrepareResult>>
                prepare;

        private volatile PrepareHold prepareHold;
        private volatile ReadInterceptor read;

        private InterceptingHandler(ZLinkLocationRepository delegate) {
            this.delegate = Objects.requireNonNull(delegate, "delegate");
        }

        @Override
        @SuppressWarnings("unchecked")
        public Object invoke(Object proxy, Method method, Object[] arguments) throws Throwable {
            var standalone = standaloneCommit;
            if (standalone != null && isStandaloneCommit(method, arguments)) {
                return standalone.apply(
                        delegate,
                        (String) arguments[0],
                        (ZLinkAuthorityExpectation) arguments[1],
                        (ZLinkAuthorityNewOwner) arguments[2],
                        (ZLinkStoreCancellation) arguments[3]);
            }
            var prepareInterceptor = prepare;
            if (prepareInterceptor != null && method.getName().equals("prepareAggregate")) {
                return prepareInterceptor.get();
            }
            var hold = prepareHold;
            if (hold != null && method.getName().equals("prepareAggregate")) {
                hold.entered().run();
                return hold.release()
                        .thenCompose(
                                ignored -> {
                                    try {
                                        return (CompletionStage<Object>)
                                                method.invoke(delegate, arguments);
                                    } catch (ReflectiveOperationException failure) {
                                        return CompletableFuture.failedFuture(failure);
                                    }
                                });
            }
            var current = commit;
            if (current != null && method.getName().equals("commitAggregate")) {
                return current.commit(
                        () ->
                                delegate.commitAggregate(
                                        (ZLinkAggregateFence) arguments[0],
                                        (List<ZLinkRelocationReplyRow>) arguments[1],
                                        (ZLinkStoreCancellation) arguments[2],
                                        (String) arguments[3],
                                        (long) arguments[4],
                                        (String) arguments[5]));
            }
            var readInterceptor = read;
            if (readInterceptor != null && method.getName().equals("read")) {
                return readInterceptor.read(
                        delegate, (String) arguments[0], (ZLinkStoreCancellation) arguments[1]);
            }
            try {
                return method.invoke(delegate, arguments);
            } catch (InvocationTargetException failure) {
                throw failure.getCause();
            }
        }
    }
}
