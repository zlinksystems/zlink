package systems.zlink.framework.runtime.channels;

import systems.zlink.framework.execution.ZLinkSerialExecutionQueue;
import systems.zlink.framework.runtime.internal.drain.ZLinkMeshDrainCoordinator;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;
import java.util.function.Consumer;
import java.util.function.Supplier;

final class ZLinkHandlerDispatch {
    private static final CompletableFuture<Void> STARTED = CompletableFuture.completedFuture(null);

    private ZLinkHandlerDispatch() {}

    static CompletionStage<Void> enqueue(
            ZLinkApplicationExecutionScheduler.Owner owner,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        return observe(owner.enqueue(operation, admission), claim, completion);
    }

    static CompletionStage<Void> enqueue(
            ZLinkApplicationExecutionScheduler.Owner owner,
            String packetName,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        return observe(owner.enqueue(operation, admission, packetName), claim, completion);
    }

    static boolean tryEnqueue(
            ZLinkApplicationExecutionScheduler.Owner owner,
            Supplier<CompletionStage<Void>> operation,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        return tryEnqueue(owner, null, operation, claim, completion);
    }

    static boolean tryEnqueue(
            ZLinkApplicationExecutionScheduler.Owner owner,
            String packetName,
            Supplier<CompletionStage<Void>> operation,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        CompletionStage<Void> result = owner.tryEnqueue(operation, packetName);
        if (result == null) return false;
        observe(result, claim, completion);
        return true;
    }

    static CompletionStage<Void> enqueue(
            ZLinkSerialExecutionQueue queue,
            Supplier<CompletionStage<Void>> operation,
            CompletableFuture<Void> admission,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        var result = new CompletableFuture<Void>();
        CompletionStage<Void> terminal = observe(result, claim, completion);
        try {
            queue.enqueue(() -> start(operation, result), admission)
                    .whenComplete(
                            (ignored, error) -> {
                                if (error != null) result.completeExceptionally(error);
                            });
        } catch (RuntimeException | Error failure) {
            result.completeExceptionally(failure);
            throw failure;
        }
        return terminal;
    }

    private static CompletionStage<Void> start(
            Supplier<CompletionStage<Void>> operation, CompletableFuture<Void> result) {
        try {
            operation
                    .get()
                    .whenComplete(
                            (ignored, error) -> {
                                if (error == null) result.complete(null);
                                else result.completeExceptionally(error);
                            });
        } catch (RuntimeException | Error failure) {
            result.completeExceptionally(failure);
        }
        return STARTED;
    }

    private static CompletionStage<Void> observe(
            CompletionStage<Void> result,
            ZLinkMeshDrainCoordinator.Claim claim,
            Consumer<Throwable> completion) {
        return result.whenComplete(
                (ignored, error) -> {
                    try {
                        if (completion != null) completion.accept(error);
                    } finally {
                        if (claim != null) claim.close();
                    }
                });
    }
}
