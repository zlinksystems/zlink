package systems.zlink.framework.kotlin

import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.suspendCancellableCoroutine
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.runtime.internal.handlers.ZLinkSuspendInvocationContext

class KotlinInvocationContextElementTest {
    @Test
    fun `suspend invocation carries one context element besides the dispatcher`() {
        val marker = Any()
        val context =
            ZLinkSuspendInvocationContext.enterEntrySpotDispatch(marker).use {
                ZLinkCoroutineInvocationContext.capture(Dispatchers.Default)
            }

        val elements = context.fold(0) { count, _ -> count + 1 }

        assertEquals(
            2,
            elements,
            "dispatcher plus one invocation element, not one per thread-local",
        )
    }

    @Test
    fun `invocation state follows the coroutine across threads and leaves them clean`() {
        val first = Executors.newSingleThreadExecutor { Thread(it, "invocation-a") }
        val second = Executors.newSingleThreadExecutor { Thread(it, "invocation-b") }
        try {
            val marker = Any()
            val actor = "actor-a"
            val context =
                ZLinkSuspendInvocationContext.enterEntrySpotDispatch(marker).use {
                    ZLinkSuspendInvocationContext.enterActorDispatch(actor).use {
                        ZLinkCoroutineInvocationContext.capture(first.asCoroutineDispatcher())
                    }
                }
            // The capturing thread was restored when the scopes closed.
            assertNull(ZLinkSuspendInvocationContext.currentEntrySpotDispatch())

            val firstThread = first.submit<Thread> { Thread.currentThread() }.get()
            val secondThread = second.submit<Thread> { Thread.currentThread() }.get()
            val seen = mutableListOf<Triple<Thread, Any?, String?>>()
            runBlocking(context) {
                seen +=
                    Triple(
                        Thread.currentThread(),
                        ZLinkSuspendInvocationContext.currentEntrySpotDispatch(),
                        ZLinkSuspendInvocationContext.currentActorDispatch(),
                    )
                withContext(second.asCoroutineDispatcher()) {
                    seen +=
                        Triple(
                            Thread.currentThread(),
                            ZLinkSuspendInvocationContext.currentEntrySpotDispatch(),
                            ZLinkSuspendInvocationContext.currentActorDispatch(),
                        )
                }
                seen +=
                    Triple(
                        Thread.currentThread(),
                        ZLinkSuspendInvocationContext.currentEntrySpotDispatch(),
                        ZLinkSuspendInvocationContext.currentActorDispatch(),
                    )
            }

            assertSame(firstThread, seen[0].first)
            assertSame(secondThread, seen[1].first)
            assertSame(firstThread, seen[2].first)
            for ((_, spot, dispatchedActor) in seen) {
                assertSame(marker, spot)
                assertEquals(actor, dispatchedActor)
            }
            for (executor in listOf(first, second)) {
                val leftover =
                    executor
                        .submit<Pair<Any?, String?>> {
                            ZLinkSuspendInvocationContext.currentEntrySpotDispatch() to
                                ZLinkSuspendInvocationContext.currentActorDispatch()
                        }
                        .get(3, TimeUnit.SECONDS)
                assertNull(leftover.first)
                assertNull(leftover.second)
            }
        } finally {
            first.shutdownNow()
            second.shutdownNow()
        }
    }

    @Test
    fun `empty context capture returns dispatcher without allocating thread context element`() {
        val jfrFile = java.nio.file.Files.createTempFile("zlink-coro-ctx-", ".jfr")
        var elementAllocations = 0L
        var capturedUnconfined: kotlin.coroutines.CoroutineContext? = null
        try {
            jdk.jfr.Recording().use { recording ->
                recording.enable("jdk.ObjectAllocationInNewTLAB")
                recording.enable("jdk.ObjectAllocationOutsideTLAB")
                recording.start()
                try {
                    repeat(500) {
                        capturedUnconfined =
                            ZLinkCoroutineInvocationContext.capture(Dispatchers.Unconfined)
                    }
                } finally {
                    recording.stop()
                    recording.dump(jfrFile)
                }
            }
            jdk.jfr.consumer.RecordingFile(jfrFile).use { reader ->
                while (reader.hasMoreEvents()) {
                    val event = reader.readEvent()
                    val eventName = event.eventType.name
                    if (
                        eventName == "jdk.ObjectAllocationInNewTLAB" ||
                            eventName == "jdk.ObjectAllocationOutsideTLAB"
                    ) {
                        val className = event.getClass("objectClass").name
                        if (
                            className.startsWith(
                                "systems.zlink.framework.kotlin.InvocationContextElement"
                            ) ||
                                className.startsWith(
                                    "systems.zlink.framework.kotlin.InvocationState"
                                )
                        ) {
                            elementAllocations++
                        }
                    }
                }
            }
        } finally {
            java.nio.file.Files.deleteIfExists(jfrFile)
        }
        assertEquals(
            0L,
            elementAllocations,
            "empty context capture must not allocate InvocationContextElement or InvocationState",
        )
        assertSame(Dispatchers.Unconfined, capturedUnconfined)
        assertSame(
            Dispatchers.Default,
            ZLinkCoroutineInvocationContext.capture(Dispatchers.Default),
        )
    }

    @Test
    fun `unconfined suspend handler completes synchronously and propagates exceptions`() {
        val invoker = ZLinkCoroutineSuspendHandlerInvoker(Dispatchers.Unconfined)
        val syncHandler = UnconfinedProbeHandler()
        val replyMethod =
            UnconfinedProbeHandler::class.java.methods.single { it.name == "syncReply" }
        val unitMethod = UnconfinedProbeHandler::class.java.methods.single { it.name == "syncUnit" }
        val failMethod = UnconfinedProbeHandler::class.java.methods.single { it.name == "syncFail" }
        val suspendMethod =
            UnconfinedProbeHandler::class.java.methods.single { it.name == "asyncReply" }

        val replyStage = invoker.invoke(syncHandler, replyMethod, arrayOf("hello"))
        assertSame(
            java.util.concurrent.CompletableFuture::class.java,
            replyStage.javaClass,
            "sync unconfined reply must return exact CompletableFuture.class",
        )
        val replyFuture = replyStage.toCompletableFuture()
        assertEquals(true, replyFuture.isDone)
        assertEquals("echo:hello", replyFuture.get(1, TimeUnit.SECONDS))

        val unitStage = invoker.invoke(syncHandler, unitMethod, arrayOf("hello"))
        assertSame(
            java.util.concurrent.CompletableFuture::class.java,
            unitStage.javaClass,
            "sync unconfined Unit handler must return exact CompletableFuture.class",
        )
        val unitFuture = unitStage.toCompletableFuture()
        assertEquals(true, unitFuture.isDone)
        assertNull(unitFuture.get(1, TimeUnit.SECONDS))

        val failStage = invoker.invoke(syncHandler, failMethod, arrayOf("boom"))
        assertSame(
            java.util.concurrent.CompletableFuture::class.java,
            failStage.javaClass,
            "sync unconfined failing handler must return exact CompletableFuture.class",
        )
        val failFuture = failStage.toCompletableFuture()
        assertEquals(true, failFuture.isDone)
        assertEquals(true, failFuture.isCompletedExceptionally)

        val asyncFuture =
            invoker.invoke(syncHandler, suspendMethod, arrayOf("later")).toCompletableFuture()
        assertEquals("async:later", asyncFuture.get(2, TimeUnit.SECONDS))

        // Non-empty ambient context must keep ThreadContextElement propagation across suspension.
        val flow =
            systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext.enterOrCreate(
                null,
                systems.zlink.framework.monitoring.ZLinkFlowOrigin.INBOUND,
            )
        val observedFlowId =
            try {
                val flowMethod =
                    UnconfinedProbeHandler::class.java.methods.single { it.name == "asyncFlowId" }
                invoker
                    .invoke(syncHandler, flowMethod, emptyArray())
                    .toCompletableFuture()
                    .get(2, TimeUnit.SECONDS) as String?
            } finally {
                flow.close()
            }
        assertNotNull(observedFlowId)
    }

    @Test
    fun `unconfined suspend handler has active job in coroutineContext`() {
        val invoker = ZLinkCoroutineSuspendHandlerInvoker(Dispatchers.Unconfined)
        val probe = UnconfinedProbeHandler()
        val syncActiveMethod =
            UnconfinedProbeHandler::class.java.methods.single { it.name == "syncJobActive" }
        val asyncActiveMethod =
            UnconfinedProbeHandler::class.java.methods.single { it.name == "asyncJobActive" }

        val syncActive =
            invoker
                .invoke(probe, syncActiveMethod, emptyArray())
                .toCompletableFuture()
                .get(2, TimeUnit.SECONDS) as Boolean
        val asyncActive =
            invoker
                .invoke(probe, asyncActiveMethod, emptyArray())
                .toCompletableFuture()
                .get(2, TimeUnit.SECONDS) as Boolean

        assertTrue(syncActive, "sync Unconfined handler must have an active Job")
        assertTrue(asyncActive, "suspending Unconfined handler must have an active Job")
    }

    @Test
    fun `unconfined suspend handler propagates future cancellation to handler job`() {
        val invoker = ZLinkCoroutineSuspendHandlerInvoker(Dispatchers.Unconfined)
        val probe = UnconfinedProbeHandler()
        val method =
            UnconfinedProbeHandler::class.java.methods.single { it.name == "awaitCancellation" }
        val started = CountDownLatch(1)
        val cancelled = AtomicBoolean(false)
        val cancelledLatch = CountDownLatch(1)

        val future =
            invoker
                .invoke(probe, method, arrayOf(started, cancelled, cancelledLatch))
                .toCompletableFuture()

        assertTrue(started.await(2, TimeUnit.SECONDS), "handler did not start")
        assertTrue(future.cancel(false), "future.cancel(false) must return true")
        assertTrue(future.isCancelled, "future must be cancelled")
        assertTrue(
            cancelledLatch.await(2, TimeUnit.SECONDS),
            "cancellation must propagate to handler coroutine Job",
        )
        assertTrue(cancelled.get(), "invokeOnCancellation must run")
    }

    class UnconfinedProbeHandler {
        suspend fun syncReply(value: String): String = "echo:$value"

        suspend fun syncUnit(value: String) {
            check(value.isNotEmpty())
        }

        suspend fun syncFail(message: String): String = throw IllegalStateException(message)

        suspend fun syncJobActive(): Boolean = coroutineContext.job.isActive

        suspend fun asyncJobActive(): Boolean {
            kotlinx.coroutines.delay(5)
            return coroutineContext.job.isActive
        }

        suspend fun awaitCancellation(
            started: CountDownLatch,
            cancelled: AtomicBoolean,
            cancelledLatch: CountDownLatch,
        ): String = suspendCancellableCoroutine { continuation ->
            continuation.invokeOnCancellation {
                cancelled.set(true)
                cancelledLatch.countDown()
            }
            started.countDown()
        }

        suspend fun asyncReply(value: String): String {
            kotlinx.coroutines.delay(5)
            return "async:$value"
        }

        suspend fun asyncFlowId(): String? {
            kotlinx.coroutines.delay(5)
            return systems.zlink.framework.runtime.internal.diagnostics.ZLinkFlowContext.current()
                ?.flowId()
        }
    }
}
