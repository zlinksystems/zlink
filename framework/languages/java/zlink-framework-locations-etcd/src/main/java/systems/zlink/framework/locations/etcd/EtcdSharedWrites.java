package systems.zlink.framework.locations.etcd;

import io.grpc.Context;

import systems.zlink.framework.locationprovider.*;
import systems.zlink.framework.locationprovider.internal.ZLinkLocationStoreLimits;

import java.util.*;
import java.util.concurrent.*;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.function.Consumer;
import java.util.function.Function;

/**
 * Coordinates conditional writes that contain {@link ZLinkStoreAdd} mutations in a single FIFO
 * queue per Store instance, merging non-conflicting entries into one etcd transaction.
 */
final class EtcdSharedWrites {
    static final class Entry {
        final ZLinkStoreWriteRequest request;
        final Set<ZLinkStoreKey> keys;
        final long encodedBytes;
        final EtcdClient.Operation operation;
        final CompletableFuture<ZLinkStoreWriteResult> result = new CompletableFuture<>();
        final AtomicBoolean completed = new AtomicBoolean();
        private ScheduledFuture<?> deadlineTask;
        private Context.CancellationListener cancellationListener;

        Entry(
                ZLinkStoreWriteRequest request,
                Set<ZLinkStoreKey> keys,
                long encodedBytes,
                EtcdClient.Operation operation) {
            this.request = request;
            this.keys = keys;
            this.encodedBytes = encodedBytes;
            this.operation = operation;
        }

        boolean isStopped() {
            return completed.get()
                    || operation.context.isCancelled()
                    || (operation.cancellation != null
                            && operation.cancellation.isCancellationRequested())
                    || operation.deadline.isExpired();
        }

        /**
         * Registers cancellation and deadline watchers. Returns {@code false} without invoking
         * {@code onStopped} if the entry is already expired or cancelled on the calling thread.
         */
        synchronized boolean attach(
                ScheduledExecutorService scheduler, Runnable onStopped, Object callerLock) {
            if (completed.get()) return false;
            long remaining = operation.deadline.timeRemaining(TimeUnit.NANOSECONDS);
            if (remaining <= 0) return false;
            boolean[] stoppedNow = {false};
            if (operation.cancellation != null) {
                Context.CancellationListener listener =
                        context -> {
                            if (Thread.holdsLock(callerLock)) stoppedNow[0] = true;
                            else onStopped.run();
                        };
                cancellationListener = listener;
                operation.context.addListener(listener, Runnable::run);
            }
            if (stoppedNow[0]) {
                detach();
                return false;
            }
            deadlineTask = scheduler.schedule(onStopped, remaining, TimeUnit.NANOSECONDS);
            return true;
        }

        synchronized void detach() {
            if (deadlineTask != null) {
                deadlineTask.cancel(false);
                deadlineTask = null;
            }
            if (cancellationListener != null) {
                operation.context.removeListener(cancellationListener);
                cancellationListener = null;
            }
        }

        record Delivery(Entry entry, ZLinkStoreWriteResult value, Throwable error) {
            void deliver() {
                if (error == null) entry.result.complete(value);
                else entry.result.completeExceptionally(EtcdClient.unwrap(error));
            }
        }

        Delivery claim(ZLinkStoreWriteResult value, Throwable error) {
            if (!completed.compareAndSet(false, true)) return null;
            if (error == null) {
                try {
                    operation.check();
                } catch (RuntimeException stopped) {
                    error = stopped;
                }
            }
            detach();
            return new Delivery(this, error == null ? value : null, error);
        }

        Delivery claimStopped(boolean closed) {
            if (closed) return claim(null, new IllegalStateException("Location Store is closed."));
            try {
                operation.check();
                return claim(null, EtcdEncoding.failure());
            } catch (RuntimeException stopped) {
                return claim(null, stopped);
            }
        }
    }

    private record NextBatch(List<Entry> batch, List<Entry> stopped, boolean wasClosed) {}

    private final ArrayDeque<Entry> waiting = new ArrayDeque<>();
    private final ScheduledExecutorService scheduler;
    private final Function<List<Entry>, CompletableFuture<Void>> runner;
    private final Consumer<List<EtcdClient.Operation>> releaseOperations;
    private boolean active;
    private boolean closed;

    EtcdSharedWrites(
            ScheduledExecutorService scheduler,
            Function<List<Entry>, CompletableFuture<Void>> runner,
            Consumer<List<EtcdClient.Operation>> releaseOperations) {
        this.scheduler = scheduler;
        this.runner = runner;
        this.releaseOperations = releaseOperations;
    }

    private List<Entry.Delivery> claimAndReleaseStopped(List<Entry> entries, boolean closed) {
        if (entries.isEmpty()) return List.of();
        List<Entry.Delivery> deliveries = new ArrayList<>(entries.size());
        List<EtcdClient.Operation> ops = new ArrayList<>(entries.size());
        for (var entry : entries) {
            var delivery = entry.claimStopped(closed);
            if (delivery != null) {
                ops.add(entry.operation);
                deliveries.add(delivery);
            }
        }
        if (!ops.isEmpty()) releaseOperations.accept(ops);
        return deliveries;
    }

    void failEntries(List<Entry> entries, boolean closed) {
        for (var delivery : claimAndReleaseStopped(entries, closed)) delivery.deliver();
    }

    void failEntriesAsync(List<Entry> entries, boolean closed) {
        List<Entry.Delivery> deliveries = claimAndReleaseStopped(entries, closed);
        if (!deliveries.isEmpty())
            CompletableFuture.runAsync(
                    () -> {
                        for (var delivery : deliveries) delivery.deliver();
                    });
    }

    static boolean hasAdd(ZLinkStoreWriteRequest request) {
        for (var mutation : request.mutations()) if (mutation instanceof ZLinkStoreAdd) return true;
        return false;
    }

    void enqueue(Entry entry) {
        boolean startNow = false;
        boolean failClosed = false;
        boolean failStopped = false;
        synchronized (this) {
            if (closed) {
                failClosed = true;
            } else if (!active) {
                active = true;
                startNow = true;
            } else if (entry.isStopped()) {
                failStopped = true;
            } else {
                waiting.addLast(entry);
                if (!entry.attach(scheduler, () -> removeStopped(entry), this)) {
                    waiting.remove(entry);
                    failStopped = true;
                }
            }
        }
        if (failClosed) failEntries(List.of(entry), true);
        else if (failStopped) failEntries(List.of(entry), false);
        else if (startNow) dispatchLoop(List.of(entry));
    }

    private void removeStopped(Entry entry) {
        boolean removed;
        synchronized (this) {
            removed = waiting.remove(entry);
            if (removed) entry.detach();
        }
        if (removed) failEntriesAsync(List.of(entry), false);
    }

    List<Entry.Delivery> close() {
        List<Entry> drained;
        synchronized (this) {
            closed = true;
            drained = new ArrayList<>(waiting);
            waiting.clear();
            for (var entry : drained) entry.detach();
        }
        return claimAndReleaseStopped(drained, true);
    }

    private void dispatchLoop(List<Entry> initial) {
        List<Entry> current = initial;
        List<Entry> stoppedAfter = List.of();
        boolean stoppedClosed = false;
        while (current != null && !current.isEmpty()) {
            AtomicBoolean returning = new AtomicBoolean();
            CompletableFuture<NextBatch> syncNext = new CompletableFuture<>();
            CompletableFuture<Void> batch;
            try {
                batch = runner.apply(current);
            } catch (RuntimeException error) {
                batch = CompletableFuture.failedFuture(error);
            }
            if (!stoppedAfter.isEmpty()) {
                failEntries(stoppedAfter, stoppedClosed);
                stoppedAfter = List.of();
                stoppedClosed = false;
            }
            batch.whenComplete(
                    (ignored, error) -> {
                        NextBatch next = pollNextBatch();
                        if (returning.compareAndSet(false, true)) {
                            syncNext.complete(next);
                        } else {
                            if (!next.batch().isEmpty()) dispatchLoop(next.batch());
                            failEntries(next.stopped(), next.wasClosed());
                        }
                    });
            if (returning.compareAndSet(false, true)) return;
            NextBatch next = syncNext.join();
            current = next.batch();
            stoppedAfter = next.stopped();
            stoppedClosed = next.wasClosed();
        }
        failEntries(stoppedAfter, stoppedClosed);
    }

    private NextBatch pollNextBatch() {
        List<Entry> batch = new ArrayList<>();
        List<Entry> stopped = new ArrayList<>();
        List<Entry> deferred = new ArrayList<>();
        Set<ZLinkStoreKey> mutatedOpaque = new HashSet<>();
        Set<ZLinkStoreKey> addedCounters = new HashSet<>();
        Set<ZLinkStoreKey> uniqueKeys = new HashSet<>();
        long totalBytes = 0;
        boolean wasClosed;

        synchronized (this) {
            wasClosed = closed;
            if (wasClosed) {
                stopped.addAll(waiting);
                waiting.clear();
                for (var entry : stopped) entry.detach();
                active = false;
            } else {
                while (!waiting.isEmpty()) {
                    Entry entry = waiting.pollFirst();
                    if (entry.isStopped()) {
                        entry.detach();
                        stopped.add(entry);
                        continue;
                    }
                    if (!batch.isEmpty()) {
                        if (conflicts(entry.request, mutatedOpaque, addedCounters)) {
                            deferred.add(entry);
                            continue;
                        }
                        if (!fits(entry, uniqueKeys, totalBytes)) {
                            deferred.add(entry);
                            break;
                        }
                    }
                    entry.detach();
                    batch.add(entry);
                    for (var mutation : entry.request.mutations()) {
                        if (mutation instanceof ZLinkStoreAdd) addedCounters.add(mutation.key());
                        else mutatedOpaque.add(mutation.key());
                    }
                    uniqueKeys.addAll(entry.keys);
                    totalBytes += entry.encodedBytes;
                }
                for (int i = deferred.size() - 1; i >= 0; i--) waiting.addFirst(deferred.get(i));
                if (batch.isEmpty()) active = false;
            }
        }
        return new NextBatch(batch, stopped, wasClosed);
    }

    private static boolean conflicts(
            ZLinkStoreWriteRequest request,
            Set<ZLinkStoreKey> mutatedOpaque,
            Set<ZLinkStoreKey> addedCounters) {
        for (var condition : request.conditions()) {
            for (var key : condition.keys()) {
                if (mutatedOpaque.contains(key)) return true;
                if (!(condition instanceof ZLinkStoreSumAtMostCondition)
                        && addedCounters.contains(key)) return true;
            }
        }
        for (var mutation : request.mutations()) {
            var key = mutation.key();
            if (mutatedOpaque.contains(key)) return true;
            if (!(mutation instanceof ZLinkStoreAdd) && addedCounters.contains(key)) return true;
        }
        return false;
    }

    private static boolean fits(Entry entry, Set<ZLinkStoreKey> uniqueKeys, long totalBytes) {
        if (totalBytes + entry.encodedBytes > ZLinkLocationStoreLimits.MAXIMUM_ENCODED_BATCH_BYTES)
            return false;
        int count = uniqueKeys.size();
        for (var key : entry.keys) if (!uniqueKeys.contains(key)) count++;
        return count <= ZLinkLocationStoreLimits.MAXIMUM_BATCH_KEYS;
    }
}
