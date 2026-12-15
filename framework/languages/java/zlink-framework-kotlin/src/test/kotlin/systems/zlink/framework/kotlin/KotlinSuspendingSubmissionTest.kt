package systems.zlink.framework.kotlin

import java.lang.reflect.InvocationHandler
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.channels.ZLinkClient
import systems.zlink.framework.channels.ZLinkRequestCall
import systems.zlink.framework.channels.ZLinkRequestStage
import systems.zlink.framework.channels.ZLinkSendCall
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls

/**
 * A suspending terminal submits without parking its carrier thread for an owner lane turn: the
 * thread is a coroutine dispatcher worker shared by every suspended caller.
 */
final class KotlinSuspendingSubmissionTest {
    @Test
    fun suspendingTerminalsSubmitWithoutWaitingForALaneTurn() {
        val mayWaitDuringSubmit = CopyOnWriteArrayList<Boolean>()
        val client = fakeClient(mayWaitDuringSubmit).kotlin()

        runBlocking {
            client.sendToChannel("channel", "message").await()
            assertEquals("reply", client.requestToChannel<String>("channel", "request").await())
        }

        assertEquals(listOf(false, false), mayWaitDuringSubmit)
        assertTrue(ZLinkBlockingCalls.mayWaitForLaneTurn(), "the scope ends with the submission")
    }

    private fun fakeClient(mayWaitDuringSubmit: MutableList<Boolean>): ZLinkClient =
        fake(ZLinkClient::class.java) { method ->
            when (method) {
                "sendToChannel" ->
                    fake(ZLinkSendCall::class.java) {
                        if (it != "submit") return@fake null
                        mayWaitDuringSubmit += ZLinkBlockingCalls.mayWaitForLaneTurn()
                        CompletableFuture.completedFuture<Void>(null)
                    }
                "requestToChannel" ->
                    fake(ZLinkRequestCall::class.java) {
                        if (it != "submit") return@fake null
                        mayWaitDuringSubmit += ZLinkBlockingCalls.mayWaitForLaneTurn()
                        requestStage("reply")
                    }
                else -> null
            }
        }

    private fun <T> fake(type: Class<T>, answer: (String) -> Any?): T {
        val handler = InvocationHandler { proxy, method, args ->
            when {
                method.declaringClass == Any::class.java ->
                    when (method.name) {
                        "toString" -> type.simpleName
                        "hashCode" -> System.identityHashCode(proxy)
                        "equals" -> proxy === args?.firstOrNull()
                        else -> null
                    }
                method.isDefault ->
                    InvocationHandler.invokeDefault(proxy, method, *(args ?: emptyArray()))
                else -> answer(method.name)
            }
        }
        @Suppress("UNCHECKED_CAST")
        return Proxy.newProxyInstance(type.classLoader, arrayOf(type), handler) as T
    }

    private fun requestStage(reply: String): ZLinkRequestStage<String> {
        val future = CompletableFuture.completedFuture(reply)
        val handler = InvocationHandler { _, method, args ->
            if (method.name == "admitted")
                return@InvocationHandler CompletableFuture.completedFuture(null)
            try {
                method.invoke(future, *(args ?: emptyArray()))
            } catch (failure: InvocationTargetException) {
                throw failure.cause ?: failure
            }
        }
        @Suppress("UNCHECKED_CAST")
        return Proxy.newProxyInstance(
            ZLinkRequestStage::class.java.classLoader,
            arrayOf(ZLinkRequestStage::class.java),
            handler,
        ) as ZLinkRequestStage<String>
    }
}
