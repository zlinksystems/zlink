package systems.zlink.framework.runtime.binding;

import systems.zlink.contracts.core.RoutingId;
import systems.zlink.contracts.errors.ZlinkSubmitException;
import systems.zlink.contracts.sockets.SubmitResult;
import systems.zlink.framework.runtime.internal.ZLinkCompletionBridge;
import systems.zlink.framework.runtime.internal.execution.ZLinkExecutionSubmission;
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;
import systems.zlink.framework.runtime.streams.ZLinkStreamRoute;

import java.util.ArrayDeque;
import java.util.ArrayList;
import java.util.List;
import java.util.Map;
import java.util.Objects;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionException;
import java.util.concurrent.CompletionStage;
import java.util.concurrent.Executor;
import java.util.concurrent.atomic.AtomicBoolean;
import java.util.concurrent.atomic.AtomicReference;
import java.util.function.BooleanSupplier;
import java.util.function.Supplier;

/** Owns reliable egress ordering for each STREAM routing ID. */
final class RidEgress {
    private static final Executor INFRASTRUCTURE =
            ZLinkExecutionSubmission.infrastructureExecutor();
    private static final Runnable NO_DISCARD = () -> {};

    private final ZLinkStateLane owner;
    private final Object routeMonitor;
    private final Map<RoutingId, CompletableFuture<ZLinkStreamRoute>> routes;
    private final AtomicBoolean closed;
    private final Map<RoutingId, Queue> queues;
    private final Executor dispatch;
    private final AtomicReference<CompletableFuture<Void>> closeCompletion =
            new AtomicReference<>();

    RidEgress(
            ZLinkStateLane owner,
            Object routeMonitor,
            Map<RoutingId, CompletableFuture<ZLinkStreamRoute>> routes,
            AtomicBoolean closed,
            Map<RoutingId, Queue> queues,
            Executor dispatch) {
        this.owner = owner;
        this.routeMonitor = routeMonitor;
        this.routes = routes;
        this.closed = closed;
        this.queues = queues;
        this.dispatch = dispatch;
    }

    boolean submitSync(RoutingId rid, Integer pushSlot, Supplier<Boolean> operation) {
        var task = new Task<>(operation, null);
        ZLinkCompletionBridge.await(register(rid, pushSlot, List.of(task)));
        try {
            if (task.grant != null) ZLinkCompletionBridge.await(task.grant);
            return invoke(task);
        } finally {
            release(task);
        }
    }

    CompletionStage<Void> submit(
            RoutingId rid,
            Integer pushSlot,
            Supplier<CompletionStage<Void>> operation,
            Runnable discard) {
        return submit(rid, pushSlot, new Task<>(operation, null), discard);
    }

    CompletionStage<Void> disconnect(
            RoutingId rid, int actorSlot, BooleanSupplier requestPending, Runnable operation) {
        var task =
                new Task<CompletionStage<Void>>(
                        () -> {
                            if (!requestPending.getAsBoolean())
                                return CompletableFuture.completedFuture(null);
                            return owner.runAsync(
                                    () -> {
                                        requireOpen();
                                        operation.run();
                                    });
                        },
                        actorSlot);
        return submit(rid, null, task, NO_DISCARD);
    }

    private CompletionStage<Void> submit(
            RoutingId rid, Integer pushSlot, Task<CompletionStage<Void>> task, Runnable discard) {
        CompletionStage<Void> registration;
        try {
            registration = register(rid, pushSlot, List.of(task));
        } catch (RuntimeException | Error failure) {
            discardAfterFailure(discard, failure);
            return failedIfClosing(failure);
        }
        return registration
                .handle(
                        (ignored, failure) -> {
                            if (failure == null) return start(task, discard, null);
                            discardAfterFailure(discard, failure);
                            return CompletableFuture.<Void>failedFuture(failure);
                        })
                .thenCompose(terminal -> terminal)
                .toCompletableFuture()
                .copy();
    }

    CompletionStage<Void> submitPair(
            RoutingId rid,
            Supplier<CompletionStage<Void>> first,
            Runnable discardFirst,
            Supplier<CompletionStage<Void>> second,
            Runnable discardSecond,
            Runnable discardBoth) {
        var head = new Task<>(first, null);
        var tail = new Task<>(second, null);
        try {
            ZLinkCompletionBridge.await(register(rid, null, List.of(head, tail)));
        } catch (RuntimeException | Error failure) {
            discardAfterFailure(discardBoth, failure);
            return failedIfClosing(failure);
        }
        return start(head, discardFirst, null)
                .handle((ignored, failure) -> failure)
                .thenCompose(failure -> start(tail, discardSecond, failure))
                .toCompletableFuture()
                .copy();
    }

    private CompletionStage<Void> register(
            RoutingId rid, Integer pushSlot, List<? extends Task<?>> tasks) {
        requireOpenForAppend();
        return owner.submitTurn(
                () -> {
                    append(rid, pushSlot, tasks);
                    return CompletableFuture.completedFuture(null);
                },
                true);
    }

    private void append(RoutingId rid, Integer pushSlot, List<? extends Task<?>> tasks) {
        var first = tasks.getFirst();
        synchronized (routeMonitor) {
            var queue = queues.computeIfAbsent(rid, Queue::new);
            if (queue.retired) throw new IllegalStateException("RID egress is retired");
            if (pushSlot != null
                    && queue.tasks.stream()
                            .anyMatch(task -> pushSlot.equals(task.disconnectSlot))) {
                throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
            }
            var route = routes.get(rid);
            for (var task : tasks) {
                task.queue = queue;
                task.route = route;
                if (!queue.tasks.isEmpty()) task.grant = new CompletableFuture<>();
                queue.tasks.addLast(task);
            }
        }
        if (first.grant == null) permit(first);
    }

    private void permit(Task<?> task) {
        if (task.disconnectSlot != null) return;
        synchronized (routeMonitor) {
            try {
                requireOpen();
                // Core decides sends registered before the first route observation.
                if (task.route != null && routes.get(task.queue.rid) != task.route) {
                    throw new ZlinkSubmitException(SubmitResult.NOT_CONNECTED);
                }
                task.firstReturn = new CompletableFuture<>();
            } catch (RuntimeException failure) {
                task.denied = failure;
            }
        }
    }

    private <T> T invoke(Task<T> task) {
        if (task.grant != null) {
            owner.awaitTurn(
                    () -> {
                        permit(task);
                        return null;
                    });
        }
        if (task.denied != null) throw task.denied;
        try {
            return task.operation.get();
        } catch (CompletionException failure) {
            return ZLinkCompletionBridge.await(CompletableFuture.failedFuture(failure));
        } finally {
            // Close waits for the first invocation to return, independently of its terminal.
            if (task.firstReturn != null) task.firstReturn.complete(null);
        }
    }

    private CompletionStage<Void> start(
            Task<CompletionStage<Void>> task, Runnable discard, Throwable prevented) {
        if (task.grant == null) return run(task, discard, prevented);
        return task.grant
                .thenCompose(
                        ignored -> {
                            try {
                                return CompletableFuture.supplyAsync(
                                        () -> run(task, discard, prevented), dispatch);
                            } catch (RuntimeException rejected) {
                                return CompletableFuture.completedFuture(
                                        run(
                                                task,
                                                discard,
                                                prevented == null ? rejected : prevented));
                            }
                        })
                .thenCompose(terminal -> terminal);
    }

    private CompletionStage<Void> run(
            Task<CompletionStage<Void>> task, Runnable discard, Throwable prevented) {
        CompletableFuture<Void> terminal;
        try {
            terminal =
                    prevented == null
                            ? Objects.requireNonNull(invoke(task), "egress terminal")
                                    .toCompletableFuture()
                            : CompletableFuture.failedFuture(prevented);
        } catch (RuntimeException | Error failure) {
            terminal = CompletableFuture.failedFuture(failure);
        }
        try {
            discard.run();
        } catch (RuntimeException | Error cleanupFailure) {
            terminal =
                    terminal.whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) throw cleanupFailure;
                                addSuppressed(unwrap(failure), cleanupFailure);
                            });
        }
        if (terminal.isDone()) {
            release(task);
            return terminal;
        }
        return terminal.whenCompleteAsync((ignored, failure) -> release(task), INFRASTRUCTURE);
    }

    List<CompletableFuture<Void>> startedReturns() {
        var returns = new ArrayList<CompletableFuture<Void>>();
        synchronized (routeMonitor) {
            for (var queue : queues.values()) {
                var head = queue.tasks.peekFirst();
                if (head != null && head.firstReturn != null && !head.firstReturn.isDone()) {
                    returns.add(head.firstReturn);
                }
            }
        }
        return returns;
    }

    void retire(RoutingId rid) {
        synchronized (routeMonitor) {
            var queue = queues.get(rid);
            if (queue != null) {
                queue.retired = true;
                reclaimIfIdle(queue);
            }
        }
    }

    void clear() {
        synchronized (routeMonitor) {
            queues.clear();
        }
    }

    private void release(Task<?> task) {
        Task<?> next;
        synchronized (routeMonitor) {
            var queue = task.queue;
            assert queue.tasks.peekFirst() == task;
            queue.tasks.removeFirst();
            next = queue.tasks.peekFirst();
            reclaimIfIdle(queue);
        }
        if (next != null) next.grant.complete(null);
    }

    private void reclaimIfIdle(Queue queue) {
        if (queue.tasks.isEmpty() && (queue.retired || !routes.containsKey(queue.rid))) {
            queues.remove(queue.rid, queue);
        }
    }

    private void requireOpen() {
        if (closed.get()) throw new ZlinkSubmitException(SubmitResult.TERMINATED);
    }

    private void requireOpenForAppend() {
        var completion = closeCompletion.get();
        if (completion != null && !completion.isDone()) {
            throw new ZlinkSubmitException(SubmitResult.TERMINATED);
        }
        if (closed.get()) {
            throw new IllegalStateException("STREAM socket is closed");
        }
    }

    CompletionStage<Void> beginClose(Supplier<CompletionStage<Void>> close) {
        var existing = closeCompletion.get();
        if (existing != null) return existing;
        var started = new CompletableFuture<Void>();
        if (!closeCompletion.compareAndSet(null, started)) return closeCompletion.get();
        try {
            close.get()
                    .whenComplete(
                            (ignored, failure) -> {
                                if (failure == null) {
                                    started.complete(null);
                                } else {
                                    closeCompletion.compareAndSet(started, null);
                                    started.completeExceptionally(failure);
                                }
                            });
        } catch (RuntimeException | Error failure) {
            closeCompletion.compareAndSet(started, null);
            started.completeExceptionally(failure);
        }
        return started;
    }

    /**
     * A close in progress is a terminal of the returned stage (§4 ShuttingDown); every other
     * registration failure, including a closed handle (§3 invalid-operation), is thrown.
     */
    private static <T> CompletionStage<T> failedIfClosing(Throwable failure) {
        if (failure instanceof ZlinkSubmitException submitFailure
                && submitFailure.getResult() == SubmitResult.TERMINATED) {
            return CompletableFuture.failedFuture(failure);
        }
        if (failure instanceof RuntimeException runtime) throw runtime;
        throw (Error) failure;
    }

    private static void discardAfterFailure(Runnable discard, Throwable failure) {
        try {
            discard.run();
        } catch (RuntimeException | Error cleanupFailure) {
            addSuppressed(unwrap(failure), cleanupFailure);
        }
    }

    private static Throwable unwrap(Throwable failure) {
        return failure instanceof CompletionException && failure.getCause() != null
                ? failure.getCause()
                : failure;
    }

    private static void addSuppressed(Throwable failure, Throwable cleanupFailure) {
        if (failure != cleanupFailure) failure.addSuppressed(cleanupFailure);
    }

    static final class Queue {
        private final RoutingId rid;
        private final ArrayDeque<Task<?>> tasks = new ArrayDeque<>();
        private boolean retired;

        private Queue(RoutingId rid) {
            this.rid = rid;
        }
    }

    private static final class Task<T> {
        private final Supplier<T> operation;
        private final Integer disconnectSlot;
        private Queue queue;
        private CompletableFuture<ZLinkStreamRoute> route;
        private CompletableFuture<Void> grant;
        private RuntimeException denied;
        private CompletableFuture<Void> firstReturn;

        private Task(Supplier<T> operation, Integer disconnectSlot) {
            this.operation = operation;
            this.disconnectSlot = disconnectSlot;
        }
    }
}
