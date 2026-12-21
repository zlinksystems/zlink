package systems.zlink.framework.kotlin

import java.lang.invoke.MethodHandle
import java.lang.invoke.MethodHandles
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.ConcurrentHashMap
import kotlin.coroutines.Continuation
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.intrinsics.COROUTINE_SUSPENDED
import kotlin.coroutines.intrinsics.suspendCoroutineUninterceptedOrReturn
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableJob
import kotlinx.coroutines.CoroutineDispatcher
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.future.future
import systems.zlink.framework.runtime.handlers.ZLinkHandlerMethodInvoker
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationAdapter

internal class ZLinkCoroutineSuspendHandlerInvoker : ZLinkSuspendInvocationAdapter {
    private val scope: CoroutineScope
    private val dispatcher: CoroutineDispatcher
    private val isDefaultScope: Boolean
    private val methodHandles = ConcurrentHashMap<Method, MethodHandle>()

    @JvmOverloads
    constructor(dispatcher: CoroutineDispatcher = Dispatchers.Default) {
        this.dispatcher = dispatcher
        this.scope =
            object : CoroutineScope {
                override val coroutineContext: CoroutineContext = dispatcher
            }
        this.isDefaultScope = true
    }

    @JvmOverloads
    constructor(scope: CoroutineScope, dispatcher: CoroutineDispatcher = Dispatchers.Default) {
        this.dispatcher = dispatcher
        this.scope = scope
        this.isDefaultScope = false
    }

    override fun supports(method: Method): Boolean =
        ZLinkHandlerMethodInvoker.isKotlinSuspendMethod(method)

    @Suppress("UNCHECKED_CAST")
    override fun invoke(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
    ): CompletionStage<Any> {
        val invocationContext = ZLinkCoroutineInvocationContext.capture(dispatcher)
        if (invocationContext === Dispatchers.Unconfined && isDefaultScope) {
            return invokeUnconfined(handler, method, logicalArguments, invocationContext)
        }
        return (scope.future(invocationContext) { invokeSuspend(handler, method, logicalArguments) }
            as CompletionStage<Any>)
    }

    @Suppress("UNCHECKED_CAST")
    private fun invokeUnconfined(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
        invocationContext: CoroutineContext,
    ): CompletionStage<Any> {
        val job = Job()
        val continuation = UnconfinedContinuation(invocationContext + job, job)
        return try {
            val result = invokeMethod(handler, method, logicalArguments, continuation)
            if (result !== COROUTINE_SUSPENDED) {
                if (job.isCancelled) {
                    CompletableFuture.failedFuture(
                        CancellationException("Coroutine job was cancelled")
                    )
                } else {
                    job.complete()
                    CompletableFuture.completedFuture(if (result === Unit) null else result)
                        as CompletionStage<Any>
                }
            } else {
                continuation as CompletionStage<Any>
            }
        } catch (ex: InvocationTargetException) {
            val error = ex.targetException ?: ex
            job.completeExceptionally(error)
            CompletableFuture.failedFuture(error)
        } catch (ex: Throwable) {
            job.completeExceptionally(ex)
            CompletableFuture.failedFuture(ex)
        }
    }

    private suspend fun invokeSuspend(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
    ): Any? = suspendCoroutineUninterceptedOrReturn { continuation ->
        val result =
            try {
                invokeMethod(handler, method, logicalArguments, continuation)
            } catch (ex: InvocationTargetException) {
                throw ex.targetException ?: ex
            }
        if (result === Unit) null else result
    }

    private fun invokeMethod(
        handler: Any,
        method: Method,
        logicalArguments: Array<Any>,
        continuation: Continuation<Any?>,
    ): Any? {
        val handle = cachedMethodHandle(method)
        if (handle != null) {
            return when (logicalArguments.size) {
                0 -> handle.invoke(handler, continuation)
                1 -> handle.invoke(handler, logicalArguments[0], continuation)
                2 -> handle.invoke(handler, logicalArguments[0], logicalArguments[1], continuation)
                3 ->
                    handle.invoke(
                        handler,
                        logicalArguments[0],
                        logicalArguments[1],
                        logicalArguments[2],
                        continuation,
                    )
                else -> {
                    val arguments = arrayOfNulls<Any>(logicalArguments.size + 2)
                    arguments[0] = handler
                    for (index in logicalArguments.indices) {
                        arguments[index + 1] = logicalArguments[index]
                    }
                    arguments[arguments.lastIndex] = continuation
                    handle.invokeWithArguments(*arguments)
                }
            }
        }
        val arguments = arrayOfNulls<Any>(logicalArguments.size + 1)
        for (index in logicalArguments.indices) {
            arguments[index] = logicalArguments[index]
        }
        arguments[arguments.lastIndex] = continuation
        return method.invoke(handler, *arguments)
    }

    private fun cachedMethodHandle(method: Method): MethodHandle? =
        methodHandles
            .computeIfAbsent(method) { target ->
                try {
                    MethodHandles.lookup().unreflect(target)
                } catch (_: IllegalAccessException) {
                    UNREFLECTABLE
                }
            }
            .takeUnless { it === UNREFLECTABLE }

    private class UnconfinedContinuation(
        override val context: CoroutineContext,
        private val job: CompletableJob,
    ) : CompletableFuture<Any?>(), Continuation<Any?> {
        override fun cancel(mayInterruptIfRunning: Boolean): Boolean {
            val cancelled = super.cancel(mayInterruptIfRunning)
            if (cancelled) {
                job.cancel()
            }
            return cancelled
        }

        @Suppress("UNCHECKED_CAST")
        fun completeSynchronously(value: Any?): Boolean {
            if (job.isCancelled) {
                completeExceptionally(CancellationException("Coroutine job was cancelled"))
                return false
            }
            val completed = complete(if (value === Unit) null else value)
            if (completed) {
                job.complete()
            }
            return completed
        }

        fun failSynchronously(error: Throwable): Boolean {
            val completed = completeExceptionally(error)
            job.completeExceptionally(error)
            return completed
        }

        override fun resumeWith(result: Result<Any?>) {
            result.fold(
                onSuccess = { value -> completeSynchronously(value) },
                onFailure = { error -> failSynchronously(error) },
            )
        }
    }

    private companion object {
        val UNREFLECTABLE: MethodHandle = MethodHandles.constant(Any::class.java, Any())
    }
}
