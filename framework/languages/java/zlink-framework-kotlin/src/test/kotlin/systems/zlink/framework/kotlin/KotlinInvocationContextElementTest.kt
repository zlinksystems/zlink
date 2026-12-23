package systems.zlink.framework.kotlin

import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.coroutineContext
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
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
    fun `empty context capture shares one element that installs the empty state`() {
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
        val unconfined = checkNotNull(capturedUnconfined)
        val default = ZLinkCoroutineInvocationContext.capture(Dispatchers.Default)
        assertSame(Dispatchers.Unconfined, unconfined[ContinuationInterceptor])
        assertSame(Dispatchers.Default, default[ContinuationInterceptor])
        assertSame(
            unconfined.minusKey(ContinuationInterceptor),
            default.minusKey(ContinuationInterceptor),
        )
        assertTrue(
            unconfined.minusKey(ContinuationInterceptor)
                is kotlinx.coroutines.ThreadContextElement<*>
        )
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

    class UnconfinedProbeHandler {
        suspend fun syncJobActive(): Boolean = coroutineContext.job.isActive

        suspend fun asyncJobActive(): Boolean {
            kotlinx.coroutines.delay(5)
            return coroutineContext.job.isActive
        }
    }
}
