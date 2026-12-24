package systems.zlink.framework.kotlin

import java.io.OutputStream
import java.io.PrintStream
import java.time.Duration
import java.util.concurrent.CompletableFuture
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.future.await
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.Timeout
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
import systems.zlink.framework.handlers.ZLinkHandlerGroup
import systems.zlink.framework.monitoring.ZLinkListenerKind
import systems.zlink.framework.runtime.configuration.DefaultZLinkFrameworkOptions
import systems.zlink.framework.runtime.host.ZLinkFrameworkRuntimeTestAccess
import systems.zlink.framework.runtime.host.ZLinkFrameworkTerminationOutcome

/** Host relocation spec §14 (3) for a request that a suspended coroutine answers. */
class KotlinSentRequestShutdownTest {
    private val waiting = CompletableFuture<Unit>()
    private val originalError = System.err

    @BeforeEach
    fun observeDrainStages() {
        System.setErr(
            object : PrintStream(OutputStream.nullOutputStream(), true, Charsets.UTF_8) {
                override fun println(line: String?) {
                    originalError.println(line)
                    if (line.orEmpty().contains("stage=sent_requests transition=started")) {
                        waiting.complete(Unit)
                    }
                }
            }
        )
    }

    @AfterEach
    fun restoreError() {
        System.setErr(originalError)
        AnsweredOnSignalHandler.answer.complete(Unit)
    }

    @Test
    @Timeout(value = 60, threadMode = Timeout.ThreadMode.SEPARATE_THREAD)
    fun shutdownCompletesTheRequestItsHostSent() {
        val serverOptions = DefaultZLinkFrameworkOptions()
        serverOptions.addHandlersFromPackageOf(AnsweredOnSignalHandler::class.java)
        serverOptions
            .addClientServerChannel("sent")
            .server()
            .setBindHost("127.0.0.1")
            .addHandlerGroup("kotlin-sent-request")
            .listen()
        ZLinkFrameworkRuntimeTestAccess.start(serverOptions).use { server ->
            val clientOptions = DefaultZLinkFrameworkOptions()
            clientOptions.configureDispatch().messageFlow(ZLinkMessageFlowLogMode.NORMAL)
            clientOptions
                .addClientServerChannel("sent")
                .client()
                .connect(server.listenerStatus(ZLinkListenerKind.CLIENT_SERVER, "sent").endpoint())
            ZLinkFrameworkRuntimeTestAccess.start(clientOptions).use { client ->
                val reply =
                    client
                        .client()
                        .requestToChannel("sent", SentRequest("one"))
                        .timeout(WAIT)
                        .submit(SentReply::class.java)
                        .toCompletableFuture()
                AnsweredOnSignalHandler.entered.get(10, TimeUnit.SECONDS)

                val shutdown = client.shutdown(WAIT).toCompletableFuture()
                // Without the wait the host stops while the coroutine is still suspended.
                CompletableFuture.anyOf(waiting, shutdown).get(10, TimeUnit.SECONDS)
                AnsweredOnSignalHandler.answer.complete(Unit)

                assertEquals(SentReply("one"), reply.get(10, TimeUnit.SECONDS))
                assertEquals(
                    ZLinkFrameworkTerminationOutcome.STOPPED,
                    shutdown.get(10, TimeUnit.SECONDS).outcome(),
                )
            }
        }
    }

    private companion object {
        val WAIT: Duration = Duration.ofSeconds(20)
    }
}

data class SentRequest(val value: String)

data class SentReply(val value: String)

@ZLinkHandlerGroup("kotlin-sent-request")
class AnsweredOnSignalHandler : ZLinkSuspendingRequestHandler<SentRequest, SentReply> {
    override suspend fun handle(request: SentRequest, context: ZLinkMessageContext): SentReply {
        entered.complete(Unit)
        answer.await()
        return SentReply(request.value)
    }

    companion object {
        val entered = CompletableFuture<Unit>()
        val answer = CompletableFuture<Unit>()
    }
}
