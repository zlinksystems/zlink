package systems.zlink.framework.kotlin

import java.lang.reflect.InvocationHandler
import java.lang.reflect.InvocationTargetException
import java.lang.reflect.Proxy
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import kotlin.coroutines.AbstractCoroutineContextElement
import kotlin.coroutines.Continuation
import kotlin.coroutines.ContinuationInterceptor
import kotlin.coroutines.CoroutineContext
import kotlin.coroutines.intrinsics.COROUTINE_SUSPENDED
import kotlin.coroutines.intrinsics.startCoroutineUninterceptedOrReturn
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotSame
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.channels.ZLinkClient
import systems.zlink.framework.channels.ZLinkRequestCall
import systems.zlink.framework.channels.ZLinkRequestHandler
import systems.zlink.framework.channels.ZLinkRequestStage
import systems.zlink.framework.channels.ZLinkSendCall
import systems.zlink.framework.channels.ZLinkSendHandler
import systems.zlink.framework.monitoring.ZLinkListenerKind
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory
import systems.zlink.framework.runtime.channels.ZLinkChannelRuntime
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.internal.backend.ZLinkBackendAdapterOptions
import systems.zlink.framework.runtime.internal.calls.ZLinkBlockingCalls
import systems.zlink.framework.runtime.internal.calls.ZLinkOneWayCalls
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer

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

    data class KtReq(val value: String)

    data class KtRes(val value: String)

    data class KtNotice(val value: String)

    class KtEchoHandler : ZLinkRequestHandler<KtReq, KtRes> {
        override fun handle(request: KtReq, context: ZLinkMessageContext) =
            CompletableFuture.completedFuture(KtRes("kt:" + request.value))
    }

    class KtNoticeHandler : ZLinkSendHandler<KtNotice> {
        companion object {
            @Volatile var latch: CountDownLatch? = null
        }

        override fun handle(
            message: KtNotice,
            context: ZLinkMessageContext,
        ): CompletableFuture<Void> {
            latch?.countDown()
            return CompletableFuture.completedFuture(null)
        }
    }

    @Test
    fun immediateCompletedSendDoesNotSuspendOrInterceptContinuation() {
        val intercepts = AtomicInteger()
        val interceptor =
            object :
                AbstractCoroutineContextElement(ContinuationInterceptor), ContinuationInterceptor {
                override fun <T> interceptContinuation(
                    continuation: Continuation<T>
                ): Continuation<T> {
                    intercepts.incrementAndGet()
                    return continuation
                }
            }
        val block: suspend () -> Unit = {
            awaitFrameworkStage(ZLinkOneWayCalls.immediateAdmission())
            val done = CompletableFuture.completedFuture("ok")
            assertEquals("ok", awaitFrameworkStage(done))
        }
        val outcome =
            block.startCoroutineUninterceptedOrReturn(
                object : Continuation<Unit> {
                    override val context: CoroutineContext = interceptor

                    override fun resumeWith(result: Result<Unit>) {
                        result.getOrThrow()
                    }
                }
            )
        assertNotSame(
            COROUTINE_SUSPENDED,
            outcome,
            "already-completed stages must return synchronously without suspending",
        )
        assertEquals(
            0,
            intercepts.get(),
            "already-completed stages must not enter suspendCancellableCoroutine",
        )
    }

    @Test
    fun completedRequestStageAwaitReturnsSynchronouslyWithoutSuspending() {
        val intercepts = AtomicInteger()
        val interceptor =
            object :
                AbstractCoroutineContextElement(ContinuationInterceptor), ContinuationInterceptor {
                override fun <T> interceptContinuation(
                    continuation: Continuation<T>
                ): Continuation<T> {
                    intercepts.incrementAndGet()
                    return continuation
                }
            }
        val stage = requestStage("fast-reply")
        val block: suspend () -> Unit = { assertEquals("fast-reply", awaitFrameworkStage(stage)) }
        val outcome =
            block.startCoroutineUninterceptedOrReturn(
                object : Continuation<Unit> {
                    override val context: CoroutineContext = interceptor

                    override fun resumeWith(result: Result<Unit>) {
                        result.getOrThrow()
                    }
                }
            )
        assertNotSame(
            COROUTINE_SUSPENDED,
            outcome,
            "already-completed ZLinkRequestStage must return synchronously without suspending",
        )
        assertEquals(
            0,
            intercepts.get(),
            "already-completed ZLinkRequestStage must not enter suspendCancellableCoroutine",
        )
    }

    @Test
    fun blockingCallbackOnFirstRequestDoesNotStallKotlinSuspendSecondRequestOnSameChannel() {
        val factory = ZLinkJavaBackendAdapterFactory()
        val adapterOpts = ZLinkBackendAdapterOptions(Duration.ofSeconds(5))
        val srvOpts = DefaultZLinkFrameworkOptions()
        srvOpts
            .addClientServerChannel("kt-iso")
            .server()
            .setBindHost("127.0.0.1")
            .listen()
            .addRequestHandler(KtEchoHandler::class.java, KtReq::class.java, KtRes::class.java)
            .addSendHandler(KtNoticeHandler::class.java, KtNotice::class.java)

        val srvBackend = factory.createChannelAdapter(adapterOpts)
        ZLinkChannelRuntime(
                srvBackend,
                factory,
                adapterOpts,
                srvOpts.registration(),
                ZLinkJsonMessageSerializer(),
                ZLinkHandlerActivator.reflection(),
            )
            .use { srv ->
                val endpoint = srv.listenerEndpoint(ZLinkListenerKind.CLIENT_SERVER, "kt-iso")
                val cliOpts = DefaultZLinkFrameworkOptions()
                cliOpts.addClientServerChannel("kt-iso").client().connect(endpoint)
                val cliBackend = factory.createChannelAdapter(adapterOpts)
                ZLinkChannelRuntime(
                        cliBackend,
                        factory,
                        adapterOpts,
                        cliOpts.registration(),
                        ZLinkJsonMessageSerializer(),
                        ZLinkHandlerActivator.reflection(),
                    )
                    .use { cli ->
                        val ktClient = (cli as ZLinkClient).kotlin()
                        // Warm up connection until server responds.
                        val warm =
                            cli.requestToChannel("kt-iso", KtReq("warm"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(KtRes::class.java)
                                .toCompletableFuture()
                                .get(5, TimeUnit.SECONDS)
                        assertEquals("kt:warm", warm.value)

                        // Verify real immediate ClientServer send fast-path does not suspend.
                        val noticeLatch = CountDownLatch(1)
                        KtNoticeHandler.latch = noticeLatch
                        val intercepts = AtomicInteger()
                        val interceptor =
                            object :
                                AbstractCoroutineContextElement(ContinuationInterceptor),
                                ContinuationInterceptor {
                                override fun <T> interceptContinuation(
                                    continuation: Continuation<T>
                                ): Continuation<T> {
                                    intercepts.incrementAndGet()
                                    return continuation
                                }
                            }
                        val sendBlock: suspend () -> Unit = {
                            ktClient.sendToChannel("kt-iso", KtNotice("fast")).await()
                        }
                        val sendOutcome =
                            sendBlock.startCoroutineUninterceptedOrReturn(
                                object : Continuation<Unit> {
                                    override val context: CoroutineContext = interceptor

                                    override fun resumeWith(result: Result<Unit>) {
                                        result.getOrThrow()
                                    }
                                }
                            )
                        assertNotSame(COROUTINE_SUSPENDED, sendOutcome)
                        assertEquals(0, intercepts.get())
                        assertTrue(noticeLatch.await(3, TimeUnit.SECONDS))

                        // PM Review #1: blocking thenAccept registered BEFORE completion on
                        // Request #1 must NOT stall Kotlin suspend Request #2 on the same channel.
                        val callbackEntered = CountDownLatch(1)
                        val releaseCallback = CountDownLatch(1)
                        val firstReply = AtomicReference<String>()
                        val req1Done =
                            cli.requestToChannel("kt-iso", KtReq("first"))
                                .timeout(Duration.ofSeconds(5))
                                .submit(KtRes::class.java)
                                .thenAccept { res ->
                                    firstReply.set(res.value)
                                    callbackEntered.countDown()
                                    releaseCallback.await(5, TimeUnit.SECONDS)
                                }
                                .toCompletableFuture()

                        assertTrue(callbackEntered.await(3, TimeUnit.SECONDS))

                        val secondReply = runBlocking {
                            ktClient
                                .requestToChannel<KtRes>("kt-iso", KtReq("second"))
                                .timeout(Duration.ofSeconds(3))
                                .await()
                        }
                        assertEquals("kt:second", secondReply.value)

                        releaseCallback.countDown()
                        req1Done.get(3, TimeUnit.SECONDS)
                        assertEquals("kt:first", firstReply.get())
                    }
            }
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
