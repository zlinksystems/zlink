package systems.zlink.framework.kotlin

import java.util.concurrent.CompletionStage
import java.util.function.Supplier
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls

/**
 * Suspends on an operation submitted by [submit]. A suspending terminal never parks its carrier
 * thread for an owner lane turn: that thread serves every coroutine of its dispatcher.
 */
internal suspend fun <T> awaitFrameworkSubmission(
    cancelOperation: Boolean = true,
    submit: Supplier<CompletionStage<T>>,
): T = awaitFrameworkStage(ZLinkBlockingCalls.submitSuspending(submit), cancelOperation)
