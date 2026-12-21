package systems.zlink.framework.kotlin

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutionException
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.suspendCancellableCoroutine
import systems.zlink.framework.channels.ZLinkRequestStage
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
    val completedFuture =
        when (stage) {
            is CompletableFuture<T> -> stage
            is ZLinkRequestStage<T> -> stage.toCompletableFuture()
            else -> null
        }
    if (completedFuture != null && completedFuture.isDone) {
        return try {
            completedFuture.join()
        } catch (failure: Throwable) {
            throw unwrapCompletionError(failure)
        }
    }
    return suspendCancellableCoroutine { continuation ->
        if (cancelOperation) {
            continuation.invokeOnCancellation {
                (completedFuture ?: stage.toCompletableFuture()).cancel(false)
            }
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
