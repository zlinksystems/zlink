package systems.zlink.framework.runtime.internal.locations;

import systems.zlink.framework.locationprovider.ZLinkStoreCancellation;

import java.util.ArrayList;
import java.util.HashSet;
import java.util.Set;
import java.util.concurrent.CancellationException;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.function.Function;

/** Separates raw Store completion from the host's observation of it. */
public final class ZLinkStoreLifetime {
    static final class Handoff extends CancellationException {
        Handoff() {
            super("Shutdown deadline expired");
        }
    }

    private final Object provider;
    private final Set<Call<?>> active = new HashSet<>();
    static final ZLinkStoreCancellation RENEWAL = () -> false;
    private boolean renewalStopped;
    private boolean expired;
    private boolean handedOff;
    private CompletableFuture<Void> closeObserver;

    public ZLinkStoreLifetime(Object provider) {
        this.provider = provider;
    }

    public <T> CompletionStage<T> submit(
            ZLinkStoreCancellation cancellation,
            Function<ZLinkStoreCancellation, CompletionStage<T>> operation) {
        var result = new CompletableFuture<T>();
        Call<T> call;
        synchronized (this) {
            if ((cancellation == RENEWAL ? renewalStopped : expired) || closeObserver != null) {
                return CompletableFuture.failedFuture(new Handoff());
            }
            call = new Call<>(cancellation, result, operation);
            active.add(call);
        }
        call.start();
        return result;
    }

    public void stopRenewals() {
        expire(true);
    }

    public void expire() {
        expire(false);
    }

    private void expire(boolean stopRenewals) {
        ArrayList<CompletableFuture<?>> observers = new ArrayList<>();
        CompletableFuture<Void> closing;
        synchronized (this) {
            if (stopRenewals) renewalStopped = true;
            else if (expired) return;
            if (!expired && stopRenewals) return;
            expired = true;
            for (Call<?> call : active) {
                if (call.observer == null || (!stopRenewals && call.cancellation == RENEWAL))
                    continue;
                handedOff = true;
                call.cancellation = null;
                observers.add(call.observer);
                call.observer = null;
            }
            closing = handedOff ? closeObserver : null;
        }
        for (CompletableFuture<?> observer : observers) {
            observer.completeExceptionally(new Handoff());
        }
        if (closing != null) closing.complete(null);
    }

    /**
     * A Store call that follows a failed operation. If the stop ended the Store before it could
     * answer, the operation keeps its own failure.
     */
    public static <T> CompletionStage<T> afterFailure(
            Throwable failure, CompletionStage<T> storeCall) {
        return storeCall.exceptionallyCompose(
                error -> {
                    Throwable cause = error;
                    while (cause instanceof CompletionException && cause.getCause() != null) {
                        cause = cause.getCause();
                    }
                    return CompletableFuture.failedFuture(
                            cause instanceof Handoff ? failure : error);
                });
    }

    public synchronized boolean handedOff() {
        return handedOff;
    }

    public CompletionStage<Void> close() {
        CompletableFuture<Void> result;
        boolean dispose;
        synchronized (this) {
            if (closeObserver != null) return closeObserver;
            closeObserver = result = new CompletableFuture<>();
            dispose = active.isEmpty();
            if (handedOff && !dispose) result.complete(null);
        }
        if (dispose) dispose(result);
        return result;
    }

    private void dispose(CompletableFuture<Void> result) {
        try {
            if (provider instanceof AutoCloseable closeable) closeable.close();
            result.complete(null);
        } catch (Exception failure) {
            if (!result.completeExceptionally(failure)) {
                System.getLogger(ZLinkStoreLifetime.class.getName())
                        .log(System.Logger.Level.ERROR, "Store close failed", failure);
            }
        }
    }

    private final class Call<T> {
        private volatile ZLinkStoreCancellation cancellation;
        private CompletableFuture<T> observer;
        private final Function<ZLinkStoreCancellation, CompletionStage<T>> operation;

        Call(
                ZLinkStoreCancellation cancellation,
                CompletableFuture<T> observer,
                Function<ZLinkStoreCancellation, CompletionStage<T>> operation) {
            this.cancellation = cancellation;
            this.observer = observer;
            this.operation = operation;
        }

        void start() {
            try {
                operation.apply(this::cancelled).whenComplete(this::complete);
            } catch (RuntimeException | Error failure) {
                // An Error ends the call as well, or the close would wait for it.
                complete(null, failure);
                throw failure;
            }
        }

        private boolean cancelled() {
            var current = cancellation;
            return current == null || current.isCancellationRequested();
        }

        private void complete(T value, Throwable failure) {
            CompletableFuture<T> result;
            CompletableFuture<Void> closing;
            synchronized (ZLinkStoreLifetime.this) {
                active.remove(this);
                result = observer;
                observer = null;
                cancellation = null;
                closing = active.isEmpty() ? closeObserver : null;
            }
            if (result != null) {
                if (failure == null) result.complete(value);
                else result.completeExceptionally(failure);
            }
            if (closing != null) dispose(closing);
        }
    }
}
