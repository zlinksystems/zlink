package systems.zlink.framework.kotlin.internal

import java.util.concurrent.CancellationException
import java.util.concurrent.CompletionStage
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.future.future
import kotlinx.coroutines.job
import systems.zlink.framework.kotlin.ZLinkCoroutineInvocationContext
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext

private class SerialShutdownSignal : ZLinkSuspendInvocationContext.ShutdownSignal {
    private val expired = kotlinx.coroutines.Job()

    override fun register(cancel: Runnable): ZLinkSuspendInvocationContext.Scope {
        val handle = expired.invokeOnCompletion { Thread.startVirtualThread(cancel) }
        return ZLinkSuspendInvocationContext.Scope { handle.dispose() }
    }

    override fun expire() {
        expired.complete()
    }
}

@JvmSynthetic
internal fun <T> CoroutineScope.applicationStage(
    dispatcher: CoroutineDispatcher,
    closing: Boolean,
    block: suspend () -> T,
): CompletionStage<T> {
    val context = ZLinkCoroutineInvocationContext.capture(dispatcher)
    val turn = ZLinkSuspendInvocationContext.currentSerialExecutionTurn()
    if (
        turn !is ZLinkSuspendInvocationContext.ShutdownSource || (closing && turn.shutdownStarted())
    ) {
        return future(context) { block() }
    }
    // A cancelled job can still return a reply. Wait for child cleanup before publishing the
    // body outcome. Only this turn's host cancellation may recover a normal reply.
    var body: Result<T>? = null
    var registration: ZLinkSuspendInvocationContext.Scope? = null
    var shutdown: CancellationException? = null
    val completed =
        future(context) {
            val job = coroutineContext.job
            registration =
                turn.onShutdown(
                    {
                        val cause = CancellationException("Host shutdown deadline expired")
                        shutdown = cause
                        job.cancel(cause)
                    },
                    ::SerialShutdownSignal,
                )
            val outcome = runCatching { block() }
            body = outcome
            outcome.getOrThrow()
        }
    return completed.handle { value, failure ->
        registration?.close()
        when {
            failure == null -> value
            failure === shutdown && body != null -> body.getOrThrow()
            else -> throw failure
        }
    }
}

private val bridgeScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)

@JvmSynthetic
internal fun <T> bridgeStage(block: suspend () -> T): CompletionStage<T> =
    bridgeScope.applicationStage(Dispatchers.Default, closing = false, block = block)

// Direct calls outside a turn expose the coroutine future for explicit cancellation.
// Inside a turn, the host cancels the Job and observes the separate reply stage.
@JvmSynthetic
@Suppress("UNCHECKED_CAST")
internal fun bridgeVoidStage(closing: Boolean, block: suspend () -> Unit): CompletionStage<Void> =
    bridgeScope.applicationStage<Void?>(Dispatchers.Default, closing) {
        block()
        null
    } as CompletionStage<Void>
