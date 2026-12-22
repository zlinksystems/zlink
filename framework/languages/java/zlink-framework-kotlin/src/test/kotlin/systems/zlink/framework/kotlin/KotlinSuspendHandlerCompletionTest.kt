package systems.zlink.framework.kotlin

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionException
import kotlin.coroutines.Continuation
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.resume
import kotlin.coroutines.resumeWithException
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.isActive
import kotlinx.coroutines.launch
import kotlinx.coroutines.suspendCancellableCoroutine
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test
import systems.zlink.framework.monitoring.ZLinkFlowOrigin
import systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext

/** When a suspend handler's call ends, with what, and which turn the handler sees meanwhile. */
class KotlinSuspendHandlerCompletionTest {
    @Test
    fun `value completes the call`() {
        assertOutcome("true value(done) []") { "done" }
    }

    @Test
    fun `Unit completes the call with null`() {
        assertOutcome("true value(null) []") {}
    }

    @Test
    fun `null completes the call`() {
        assertOutcome("true value(null) []") { null }
    }

    @Test
    fun `synchronous exception fails the call`() {
        assertOutcome("true IllegalStateException(boom) []") { error("boom") }
    }

    @Test
    fun `value after a suspension completes the call`() {
        assertOutcome("false value(later) []", drive = { resume("later") }) { suspendHere() }
    }

    @Test
    fun `exception after a suspension fails the call`() {
        assertOutcome(
            "false IllegalStateException(later-boom) []",
            drive = { fail(IllegalStateException("later-boom")) },
        ) {
            suspendHere()
        }
    }

    @Test
    fun `call waits for a child that outlives the handler body`() {
        assertOutcome(
            "false value(body) [body, done=false, child]",
            drive = { future ->
                events += "done=${future.isDone}"
                resume("child")
            },
        ) {
            CoroutineScope(currentCoroutineContext()).launch { events += suspendHere() }
            events += "body"
            "body"
        }
    }

    @Test
    fun `child failure after the handler body fails the call`() {
        assertOutcome(
            "false IllegalStateException(child-boom) []",
            drive = { fail(IllegalStateException("child-boom")) },
        ) {
            CoroutineScope(currentCoroutineContext()).launch { suspendHere() }
            "body"
        }
    }

    @Test
    fun `child failure while the handler is suspended fails the call`() {
        val child = Probe()
        assertOutcome(
            "false IllegalStateException(child-boom) [active=false]",
            drive = {
                child.fail(IllegalStateException("child-boom"))
                events += "active=${job.isActive}"
            },
        ) {
            job = currentCoroutineContext()
            CoroutineScope(currentCoroutineContext()).launch { child.suspendHere() }
            suspendHere()
        }
    }

    @Test
    fun `handler can await its own child`() {
        assertOutcome("false value(child) []", drive = { resume("child") }) {
            CoroutineScope(currentCoroutineContext()).async { suspendHere() }.await()
        }
    }

    @Test
    fun `cancelling the call cancels a suspended handler`() {
        assertOutcome(
            "false CancellationException(null) [JobCancellationException, cancelled=true, active=false]",
            drive = { future ->
                events += "cancelled=${future.cancel(false)}"
                events += "active=${job.isActive}"
            },
        ) {
            job = currentCoroutineContext()
            try {
                suspendHere()
            } catch (failure: CancellationException) {
                events += describe(failure)
                throw failure
            }
        }
    }

    @Test
    fun `cancelling the call cancels a child that outlives the handler body`() {
        assertOutcome(
            "false CancellationException(null) [JobCancellationException]",
            drive = { future -> future.cancel(false) },
        ) {
            CoroutineScope(currentCoroutineContext()).launch {
                try {
                    suspendHere()
                } catch (failure: CancellationException) {
                    events += describe(failure)
                    throw failure
                }
            }
            "body"
        }
    }

    @Test
    fun `failure of an already cancelled handler stays unreported`() {
        assertOutcome(
            "false CancellationException(null) []",
            drive = { future -> future.cancel(false) },
        ) {
            try {
                suspendHere()
            } catch (_: CancellationException) {
                error("cleanup-boom")
            }
        }
    }

    @Test
    fun `handler that cancels its own job fails with that cancellation`() {
        assertOutcome("true JobCancellationException []") {
            currentCoroutineContext().cancel()
            "ignored"
        }
        assertOutcome("true CancellationException(mine) []") {
            currentCoroutineContext().cancel(CancellationException("mine"))
            "ignored"
        }
    }

    @Test
    fun `failure after the handler cancelled its own job is the result`() {
        assertOutcome("true IllegalStateException(boom) []") {
            currentCoroutineContext().cancel(CancellationException("mine"))
            error("boom")
        }
    }

    @Test
    fun `cancellation cause survives as the result of the call`() {
        assertOutcome("true CancellationException(mine) <- IllegalStateException(root) []") {
            val cause = IllegalStateException("root")
            currentCoroutineContext().cancel(CancellationException("mine", cause))
            "ignored"
        }
    }

    @Test
    fun `handler resumed inside another turn does not see that turn`() {
        val other = Any()
        assertOutcome(
            "false value(null) [null null null, turn restored=true]",
            drive = {
                ZLinkSuspendInvocationContext.enterEntrySpotDispatch(other).use {
                    ZLinkSuspendInvocationContext.enterActorDispatch("other-actor").use {
                        ZLinkFlowContext.enterOrCreate(null, ZLinkFlowOrigin.INBOUND).use {
                            val flow = ZLinkFlowContext.current()
                            resume("ignored")
                            val restored =
                                ZLinkSuspendInvocationContext.currentEntrySpotDispatch() ===
                                    other &&
                                    ZLinkSuspendInvocationContext.currentActorDispatch() ==
                                        "other-actor" &&
                                    ZLinkFlowContext.current() === flow
                            events += "turn restored=$restored"
                        }
                    }
                }
            },
        ) {
            suspendHere()
            events +=
                "${ZLinkSuspendInvocationContext.currentEntrySpotDispatch()} " +
                    "${ZLinkSuspendInvocationContext.currentActorDispatch()} " +
                    "${ZLinkFlowContext.current()}"
            null
        }
    }

    @Test
    fun `handlers resumed inside one another keep their own empty context`() {
        val inner = Probe()
        assertOutcome(
            "false value(outer) [outer=null, inner=null]",
            drive = {
                ZLinkSuspendInvocationContext.enterActorDispatch("other-actor").use {
                    resume("outer")
                }
                assertNull(ZLinkSuspendInvocationContext.currentActorDispatch())
            },
        ) {
            val outer = this
            CoroutineScope(currentCoroutineContext()).launch {
                inner.suspendHere()
                outer.events += "inner=${ZLinkSuspendInvocationContext.currentActorDispatch()}"
            }
            val value = suspendHere()
            ZLinkSuspendInvocationContext.enterActorDispatch("nested").use { inner.resume("inner") }
            events += "outer=${ZLinkSuspendInvocationContext.currentActorDispatch()}"
            value
        }
    }

    private class Probe {
        val events = mutableListOf<String>()
        lateinit var job: CoroutineContext
        private lateinit var suspended: Continuation<String>

        suspend fun suspendHere(): String = suspendCancellableCoroutine { suspended = it }

        fun resume(value: String) = suspended.resume(value)

        fun fail(failure: Throwable) = suspended.resumeWithException(failure)
    }

    private class Handler(private val probe: Probe, private val body: suspend Probe.() -> Any?) {
        suspend fun handle(): Any? = probe.body()
    }

    private fun assertOutcome(
        expected: String,
        drive: Probe.(CompletableFuture<Any>) -> Unit = {},
        body: suspend Probe.() -> Any?,
    ) = assertEquals(expected, outcome(drive, body))

    /** Resumptions run inline on this thread, so every step has a fixed order. */
    private fun outcome(
        drive: Probe.(CompletableFuture<Any>) -> Unit,
        body: suspend Probe.() -> Any?,
    ): String {
        val probe = Probe()
        val thread = Thread.currentThread()
        val previousHandler = thread.uncaughtExceptionHandler
        thread.setUncaughtExceptionHandler { _, failure ->
            probe.events += "uncaught ${describe(failure)}"
        }
        try {
            val method = Handler::class.java.methods.single { it.name == "handle" }
            val future =
                INVOKER.invoke(Handler(probe, body), method, emptyArray()).toCompletableFuture()
            val doneOnReturn = future.isDone
            probe.drive(future)
            var result = "pending"
            future.whenComplete { value, failure ->
                result = if (failure == null) "value($value)" else describe(failure)
            }
            return "$doneOnReturn $result ${probe.events}"
        } finally {
            thread.uncaughtExceptionHandler = previousHandler
        }
    }

    private companion object {
        val INVOKER = ZLinkCoroutineSuspendHandlerInvoker(Dispatchers.Unconfined)

        fun describe(failure: Throwable): String {
            check(failure !is CompletionException) { "unexpected wrapper: $failure" }
            // Stack-trace recovery wraps an exception in a copy of itself when assertions are on.
            val recovered = failure.cause?.takeIf { it.toString() == failure.toString() }
            if (recovered != null) return describe(recovered)
            // The library's own cancellation names one of its internal classes.
            if (failure.javaClass.simpleName == "JobCancellationException")
                return "JobCancellationException"
            val cause = failure.cause?.let { " <- ${describe(it)}" }.orEmpty()
            val suppressed = failure.suppressed.map { describe(it) }.ifEmpty { "" }
            return "${failure.javaClass.simpleName}(${failure.message})$cause$suppressed"
        }
    }
}
