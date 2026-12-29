package systems.zlink.framework.kotlin

import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.util.concurrent.CancellationException
import java.util.concurrent.CompletionStage
import kotlin.coroutines.Continuation
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.intrinsics.COROUTINE_SUSPENDED
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlin.coroutines.suspendCoroutine
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.future.future
import kotlinx.coroutines.job
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext

internal class ZLinkCoroutineSuspendHandlerInvoker : ZLinkSuspendInvocationAdapter {
    private val scope: CoroutineScope
    private val dispatcher: CoroutineDispatcher

    @JvmOverloads
    constructor(dispatcher: CoroutineDispatcher = Dispatchers.Default) {
        this.dispatcher = dispatcher
        this.scope =
            object : CoroutineScope {
                override val coroutineContext: CoroutineContext = dispatcher
            }
    }

    @JvmOverloads
    constructor(scope: CoroutineScope, dispatcher: CoroutineDispatcher = Dispatchers.Default) {
        this.dispatcher = dispatcher
        this.scope = scope
    }

    override fun supports(method: Method): Boolean =
        ZLinkHandlerMethodInvoker.isKotlinSuspendMethod(method)

    @Suppress("UNCHECKED_CAST")
    override fun invoke(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
    ): CompletionStage<Any> {
        return scope.applicationStage(dispatcher) {
            invokeSuspend(handler, method, logicalArguments)
        } as CompletionStage<Any>
    }

    private suspend fun invokeSuspend(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
    ): Any? = suspendCoroutine { continuation ->
        val arguments = arrayOfNulls<Any>(logicalArguments.size + 1)
        for (index in logicalArguments.indices) {
            arguments[index] = logicalArguments[index]
        }
        @Suppress("UNCHECKED_CAST")
        arguments[arguments.lastIndex] = continuation as Continuation<Any?>
        try {
            val result = method.invoke(handler, *arguments)
            if (result !== COROUTINE_SUSPENDED) {
                continuation.resume(if (result === Unit) null else result)
            }
        } catch (ex: InvocationTargetException) {
            continuation.resumeWithException(ex.targetException ?: ex)
        } catch (ex: Throwable) {
            continuation.resumeWithException(ex)
        }
    }
}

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

internal fun <T> CoroutineScope.applicationStage(
    dispatcher: CoroutineDispatcher,
    closing: Boolean = false,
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
            failure === shutdown && body != null -> body!!.getOrThrow()
            else -> throw failure
        }
    }
}
