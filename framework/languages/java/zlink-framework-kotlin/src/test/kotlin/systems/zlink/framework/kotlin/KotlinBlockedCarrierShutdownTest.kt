package systems.zlink.framework.kotlin

import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.awaitCancellation
import kotlinx.coroutines.currentCoroutineContext
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.handlers.ZLinkHandlerGroup
import systems.zlink.framework.monitoring.ZLinkListenerKind
import systems.zlink.framework.runtime.binding.ZLinkJavaBackendAdapterFactory
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.testsupport.ChildJvm
import systems.zlink.framework.testsupport.ZLinkBlockedCarriers
import systems.zlink.framework.testsupport.ZLinkHostServing

/** Host relocation spec §14 (6) for a host whose accepted handler is a suspended coroutine. */
class KotlinBlockedCarrierShutdownTest {
    @Test
    fun hostRelocationSection14CoroutineReply() {
        val options = DefaultZLinkFrameworkOptions()
        options.addHandlersFromPackageOf(CleanupHandler::class.java)
        options
            .addClientServerChannel("cleanup")
            .server()
            .setBindHost("127.0.0.1")
            .addHandlerGroup("kotlin-shutdown-cleanup")
            .listen()
        ZLinkFrameworkRuntimeTestAccess.start(options).use { server ->
            val clientOptions = DefaultZLinkFrameworkOptions()
            clientOptions
                .addClientServerChannel("cleanup")
                .client()
                .connect(
                    server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "cleanup").endpoint()
                )
            ZLinkFrameworkRuntimeTestAccess.start(clientOptions).use { client ->
                val reply =
                    client
                        .client()
                        .requestToChannel("cleanup", HeldRequest("reply"))
                        .timeout(Duration.ofSeconds(30))
                        .submit(HeldReply::class.java)
                        .toCompletableFuture()
                val handler = CleanupHandler.entered.get(10, TimeUnit.SECONDS)
                val shutdown = server.shutdown(Duration.ofMillis(200)).toCompletableFuture()
                try {
                    handler.cleaning.get(10, TimeUnit.SECONDS)
                    assertTrue(!shutdown.isDone)
                    assertTrue(!reply.isDone)
                } finally {
                    handler.release.complete(Unit)
                    handler.pending.cancel()
                }
                assertEquals(HeldReply("reply"), reply.get(10, TimeUnit.SECONDS))
                assertEquals("DEADLINE_EXCEEDED", shutdown.get(10, TimeUnit.SECONDS).reason().name)
            }
        }
    }

    @Test
    fun deadlineForcesTheStopWhileEveryCarrierIsHeld() {
        val report =
            ZLinkBlockedCarriers.reports(
                ChildJvm.runInJvm(
                    KotlinBlockedCarrierShutdownProbe::class.java,
                    ZLinkBlockedCarriers.jvmOptions(),
                )
            )

        val released = report.getValue("RELEASED_MS").toLong()
        val expired = report["STORES_EXPIRED_MS"]?.toLong()
        assertTrue(expired != null && expired < released, report.toString())
        assertEquals("FORCE_STOPPED/DEADLINE_EXCEEDED", report["RESULT"], report.toString())
        assertEquals("0", report["THREADS_LEFT"], report.toString())
    }
}

data class HeldRequest(val value: String)

data class HeldReply(val value: String)

@ZLinkHandlerGroup("kotlin-blocked-carrier")
class SuspendedForeverHandler : ZLinkSuspendingRequestHandler<HeldRequest, HeldReply> {
    override suspend fun handle(request: HeldRequest, context: ZLinkMessageContext): HeldReply {
        entered.countDown()
        awaitCancellation()
    }

    companion object {
        val entered = CountDownLatch(1)
    }
}

object KotlinBlockedCarrierShutdownProbe {
    @JvmStatic
    fun main(args: Array<String>) {
        ZLinkBlockedCarriers.runAndExit {
            run()
            null
        }
    }

    private fun run() {
        val options = DefaultZLinkFrameworkOptions()
        options.addHandlersFromPackageOf(SuspendedForeverHandler::class.java)
        options
            .addClientServerChannel("held")
            .server()
            .setBindHost("127.0.0.1")
            .addHandlerGroup("kotlin-blocked-carrier")
            .listen()
        val backend = ZLinkJavaBackendAdapterFactory()
        val server = ZLinkFrameworkRuntimeTestAccess.startHost(options, backend)
        ZLinkHostServing.await(server)

        val clientOptions = DefaultZLinkFrameworkOptions()
        clientOptions
            .addClientServerChannel("held")
            .client()
            .connect(server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "held").endpoint())
        ZLinkFrameworkRuntimeTestAccess.startHost(clientOptions, backend)
            .client()
            .requestToChannel("held", HeldRequest("hold"))
            .timeout(Duration.ofSeconds(60))
            .submit(HeldReply::class.java)
        check(SuspendedForeverHandler.entered.await(10, TimeUnit.SECONDS)) {
            "handler was not entered"
        }

        ZLinkBlockedCarriers.hold()
        val deadline = Duration.ofSeconds(1)
        ZLinkBlockedCarriers.reportStop(options.registration(), deadline, true, { false }) {
            server.shutdown(deadline)
        }
    }
}

@ZLinkHandlerGroup("kotlin-shutdown-cleanup")
class CleanupHandler : ZLinkSuspendingRequestHandler<HeldRequest, HeldReply> {
    val pending = CompletableDeferred<Unit>()
    val release = CompletableDeferred<Unit>()
    val cleaning = CompletableFuture<Unit>()

    override suspend fun handle(request: HeldRequest, context: ZLinkMessageContext): HeldReply {
        CoroutineScope(currentCoroutineContext()).launch(start = CoroutineStart.UNDISPATCHED) {
            try {
                pending.await()
            } finally {
                withContext(NonCancellable) {
                    cleaning.complete(Unit)
                    release.await()
                }
            }
        }
        entered.complete(this)
        return HeldReply(request.value)
    }

    companion object {
        val entered = CompletableFuture<CleanupHandler>()
    }
}
