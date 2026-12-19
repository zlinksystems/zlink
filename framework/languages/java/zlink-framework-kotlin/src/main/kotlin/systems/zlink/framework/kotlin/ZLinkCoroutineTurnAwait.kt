package systems.zlink.framework.kotlin

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutionException
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.suspendCancellableCoroutine
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls

public suspend fun <T> CompletionStage<T>.await(): T = awaitFrameworkStage(this)

@PublishedApi
internal suspend fun <T> awaitFrameworkStage(
    stage: CompletionStage<T>,
    cancelOperation: Boolean = true,
): T {
    if (ZLinkOneWayCalls.isImmediateAdmission(stage)) {
        @Suppress("UNCHECKED_CAST")
        return null as T
    }
    if (stage is CompletableFuture<T> && stage.isDone) {
        return try {
            stage.join()
        } catch (failure: Throwable) {
            throw unwrapCompletionError(failure)
        }
    }
    return suspendCancellableCoroutine { continuation ->
        if (cancelOperation) {
            continuation.invokeOnCancellation { stage.toCompletableFuture().cancel(false) }
        }
        stage.whenComplete { value, error ->
            if (error == null) {
                continuation.resume(value)
            } else {
                continuation.resumeWithException(unwrapCompletionError(error))
            }
        }
    }
}

private fun unwrapCompletionError(error: Throwable): Throwable =
    when (error) {
        is CompletionException,
        is ExecutionException -> error.cause ?: error
        else -> error
    }
