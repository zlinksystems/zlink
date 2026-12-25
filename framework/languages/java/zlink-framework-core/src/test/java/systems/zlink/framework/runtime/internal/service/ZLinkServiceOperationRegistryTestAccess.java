package systems.zlink.framework.runtime.internal.service;

import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane;

import java.util.UUID;
import java.util.concurrent.CompletableFuture;
import java.util.concurrent.ForkJoinPool;
import java.util.concurrent.ForkJoinTask;
import java.util.concurrent.TimeUnit;

public final class ZLinkServiceOperationRegistryTestAccess {
    private ZLinkServiceOperationRegistryTestAccess() {}

    public static ZLinkStateLane ownerLane(ZLinkServiceOperationRegistry registry) {
        return registry.ownerLaneForTest();
    }

    public static UUID onlyPendingId(ZLinkServiceOperationRegistry registry) {
        var ids = registry.pendingIdsForTest();
        if (ids.size() != 1) throw new AssertionError("expected one pending request: " + ids);
        return ids.iterator().next();
    }

    public static ForkJoinPool completionPool() throws Exception {
        var pool = new CompletableFuture<ForkJoinPool>();
        var dispatcher = ZLinkServiceCompletionDispatcher.INSTANCE;
        var probe =
                new ZLinkServiceCompletionDispatcher.WorkItem() {
                    @Override
                    void dispatch() {
                        pool.complete(ForkJoinTask.getPool());
                    }
                };
        dispatcher.register(probe);
        dispatcher.post(probe);
        return pool.get(5, TimeUnit.SECONDS);
    }

    public static boolean maintenanceStarted(ZLinkServiceOperationRegistry registry) {
        return registry.maintenance != null;
    }

    public static boolean deadlineVisitPosted(ZLinkServiceOperationRegistry registry) {
        // With an entry pending, the worker parks indefinitely only after posting its visit.
        return registry.maintenanceTickForTest() == -2
                && registry.maintenance.getState() == Thread.State.WAITING;
    }

    public static void markEndedForTest(ZLinkServiceOperationRegistry.Operation<?> operation) {
        operation.markEnded();
    }
}
