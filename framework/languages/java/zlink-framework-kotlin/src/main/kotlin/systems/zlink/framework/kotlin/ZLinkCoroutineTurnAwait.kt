package systems.zlink.framework.kotlin

import java.util.concurrent.CompletionException
import java.util.concurrent.CompletionStage
import java.util.concurrent.ExecutionException
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.suspendCancellableCoroutine
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls

public suspend fun <T> CompletionStage<T>.await(): T = awaitFrameworkStage(this)

@PublishedApi
internal suspend fun <T> awaitFrameworkStage(
    stage: CompletionStage<T>,
    cancelOperation: Boolean = true,
): T {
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

/**
 * Suspends on an operation submitted by [submit]. A suspending terminal never parks its carrier
 * thread for an owner lane turn: that thread serves every coroutine of its dispatcher.
 */
internal suspend fun <T> awaitFrameworkSubmission(
    cancelOperation: Boolean = true,
    submit: () -> CompletionStage<T>,
): T = awaitFrameworkStage(ZLinkBlockingCalls.submitSuspending { submit() }, cancelOperation)

private fun unwrapCompletionError(error: Throwable): Throwable =
    when (error) {
        is CompletionException,
        is ExecutionException -> error.cause ?: error
        else -> error
    }
