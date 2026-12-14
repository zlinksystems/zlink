package systems.zlink.framework.kotlin

import java.lang.reflect.InvocationHandler
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Method
import java.lang.reflect.Proxy
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import java.util.concurrent.atomic.AtomicInteger
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertInstanceOf
import org.junit.jupiter.api.Test
import systems.zlink.framework.actors.ZLinkActorCreateCall
import systems.zlink.framework.actors.ZLinkActorCreateResult
import systems.zlink.framework.actors.ZLinkActorGetOrCreateCall
import systems.zlink.framework.actors.ZLinkActorManager
import systems.zlink.framework.channels.ZLinkClient
import systems.zlink.framework.channels.ZLinkFanoutClient
import systems.zlink.framework.channels.ZLinkFanoutPublishCall
import systems.zlink.framework.channels.ZLinkRequestCall
import systems.zlink.framework.channels.ZLinkRequestStage
import systems.zlink.framework.channels.ZLinkSendCall
import systems.zlink.framework.errors.ZLinkFrameworkErrorKind
import systems.zlink.framework.errors.ZLinkFrameworkException
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.runtime.internal.execution.ZLinkStateLane
import systems.zlink.framework.spots.ZLinkSpotCreateCall
import systems.zlink.framework.spots.ZLinkSpotCreateResult
import systems.zlink.framework.spots.ZLinkSpotGetOrCreateCall
import systems.zlink.framework.spots.ZLinkSpotManager
import systems.zlink.framework.spots.ZLinkWorkerCall
import systems.zlink.framework.streams.ZLinkSessionClient
import systems.zlink.framework.streams.ZLinkSessionReplyCall
import systems.zlink.framework.streams.ZLinkSessionSendCall

final class KotlinBlockingSubmitSyncTest {
    @Test
    fun allMissingKotlinWrappersReturnTheJavaBlockingCompletion() {
        val submitCount = AtomicInteger()
        blockingCalls(submitCount).forEach { (call, expected) -> assertEquals(expected, call()) }
        assertEquals(8, submitCount.get())
    }

    @Test
    fun allMissingKotlinWrappersRejectRuntimeThreadsBeforeSubmitting() {
        val lane = ZLinkStateLane(Runnable::run)
        val submitCount = AtomicInteger()
        try {
            lane
                .runAsync {
                    blockingCalls(submitCount).forEach { (call, _) ->
                        val thrown = runCatching(call).exceptionOrNull()
                        assertInstanceOf(ZLinkFrameworkException::class.java, thrown)
                        assertEquals(
                            ZLinkFrameworkErrorKind.INVALID_OPERATION,
                            (thrown as ZLinkFrameworkException).kind(),
                        )
                    }
                }
                .toCompletableFuture()
                .join()
            assertEquals(0, submitCount.get())
        } finally {
            lane.closeAsync().toCompletableFuture().join()
        }
    }

    private fun blockingCalls(submitCount: AtomicInteger): List<Pair<() -> Any?, Any?>> {
        val actorResult = ZLinkActorCreateResult.Rejected(ZLinkMessage.empty())
        val spotResult = ZLinkSpotCreateResult(null, null, ZLinkMessage.empty())
        val client =
            fake(ZLinkClient::class.java) { method, _ ->
                    when (method.name) {
                        "sendToChannel" -> fakeCall(ZLinkSendCall::class.java, submitCount)
                        "requestToChannel" -> fakeCall(ZLinkRequestCall::class.java, submitCount)
                        else -> null
                    }
                }
                .kotlin()
        val fanout =
            fake(ZLinkFanoutClient::class.java) { _, _ ->
                    fakeCall(ZLinkFanoutPublishCall::class.java, submitCount)
                }
                .kotlin()
        val actors =
            fake(ZLinkActorManager::class.java) { method, _ ->
                    when (method.name) {
                        "create" ->
                            fakeCall(ZLinkActorCreateCall::class.java, submitCount, actorResult)
                        "getOrCreate" ->
                            fakeCall(
                                ZLinkActorGetOrCreateCall::class.java,
                                submitCount,
                                actorResult,
                            )
                        else -> null
                    }
                }
                .kotlin()
        val spots =
            fake(ZLinkSpotManager::class.java) { method, _ ->
                    when (method.name) {
                        "create" ->
                            fakeCall(ZLinkSpotCreateCall::class.java, submitCount, spotResult)
                        "getOrCreate" ->
                            fakeCall(ZLinkSpotGetOrCreateCall::class.java, submitCount, spotResult)
                        else -> null
                    }
                }
                .kotlin()
        val sessions =
            fake(ZLinkSessionClient::class.java) { method, _ ->
                    when (method.name) {
                        "send" -> fakeCall(ZLinkSessionSendCall::class.java, submitCount)
                        "reply" -> fakeCall(ZLinkSessionReplyCall::class.java, submitCount)
                        else -> null
                    }
                }
                .kotlin()
        val worker =
            fakeCall<ZLinkWorkerCall<String>>(
                    ZLinkWorkerCall::class.java as Class<ZLinkWorkerCall<String>>,
                    submitCount,
                    "worker",
                )
                .kotlin()
        return listOf(
            { client.sendToChannel("channel", "message").submit_sync() } to Unit,
            { fanout.publish("channel", "topic", "event").submit_sync() } to Unit,
            {
                client.requestToChannel("channel", "request", String::class).submit_sync()
            } to "reply",
            { actors.create("actor", "type").submit_sync() } to actorResult,
            { spots.create("type").submit_sync() } to spotResult,
            { sessions.send("message").submit_sync() } to Unit,
            { sessions.reply("message").submit_sync() } to Unit,
            { worker.submit_sync() } to "worker",
        )
    }

    private fun <T> fakeCall(
        type: Class<T>,
        submitCount: AtomicInteger,
        completion: Any? = null,
    ): T =
        fake(type) { method, _ ->
            if (method.name != "submit") return@fake null
            submitCount.incrementAndGet()
            when {
                ZLinkRequestStage::class.java.isAssignableFrom(method.returnType) ->
                    requestStage("reply")
                CompletionStage::class.java.isAssignableFrom(method.returnType) ->
                    CompletableFuture.completedFuture(completion)
                else -> null
            }
        }

    private fun <T> fake(type: Class<T>, answer: (Method, Array<out Any?>) -> Any?): T {
        val handler = InvocationHandler { proxy, method, args ->
            when (method.declaringClass) {
                Any::class.java ->
                    when (method.name) {
                        "toString" -> type.simpleName
                        "hashCode" -> System.identityHashCode(proxy)
                        "equals" -> proxy === args?.firstOrNull()
                        else -> null
                    }
                else ->
                    if (method.isDefault)
                        InvocationHandler.invokeDefault(proxy, method, *(args ?: emptyArray()))
                    else answer(method, args ?: emptyArray())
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
