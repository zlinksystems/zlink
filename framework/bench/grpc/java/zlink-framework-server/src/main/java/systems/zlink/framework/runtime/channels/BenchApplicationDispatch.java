/* SPDX-License-Identifier: MPL-2.0 */

package systems.zlink.framework.runtime.channels;

import systems.zlink.contracts.messaging.Received;
import systems.zlink.framework.execution.ZLinkWorkerPool;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobContext;
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;

import java.util.List;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.Executor;
import java.util.concurrent.Executors;
import java.util.function.Consumer;

/** Connects the binding-shaped bench ingress to the route dispatch scheduler. */
public final class BenchApplicationDispatch implements AutoCloseable {
    private static final String OWNER = "bench";
    private static final CompletableFuture<Void> HANDLED = CompletableFuture.completedFuture(null);

    private final java.util.concurrent.ExecutorService executor = Executors.newVirtualThreadPerTaskExecutor();
    private final ZLinkApplicationExecutionScheduler.Owner owner =
            ZLinkApplicationExecutionScheduler.shared(executor, ZLinkWorkerPool.defaultMaxThreads()).register();
    private final ZLinkMeshDrainCoordinator drain = new ZLinkMeshDrainCoordinator(List.of(OWNER));

    public Executor executor() {
        return executor;
    }

    public void submit(
            ZLinkApplicationJobQueue.Permit permit, Received record, Runnable handler,
            Consumer<Throwable> report) {
        var claim = drain.tryClaim(OWNER);
        try (var ignored = ZLinkApplicationJobContext.enter(permit)) {
            ZLinkHandlerDispatch.enqueue(
                    owner, () -> {
                        handler.run();
                        return HANDLED;
                    }, null, claim, failure -> {
                        try (record) {
                            if (failure != null) report.accept(failure);
                        }
                    });
        } catch (RuntimeException | Error failure) {
            claim.close();
            throw failure;
        }
    }

    @Override
    public void close() {
        drain.sealAndAwaitZero(OWNER).toCompletableFuture().join();
        executor.close();
    }
}
