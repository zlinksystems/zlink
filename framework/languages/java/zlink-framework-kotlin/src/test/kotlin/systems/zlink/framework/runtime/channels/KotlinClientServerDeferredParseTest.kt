/* SPDX-License-Identifier: Elastic-2.0 */
package systems.zlink.framework.runtime.channels

import java.nio.charset.StandardCharsets
import java.util.OptionalLong
import java.util.concurrent.CompletableFuture
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference
import java.util.logging.Handler
import java.util.logging.Level
import java.util.logging.LogRecord
import java.util.logging.Logger
import kotlin.coroutines.Continuation
import kotlin.coroutines.resume
import kotlin.coroutines.suspendCoroutine
import kotlinx.coroutines.Dispatchers
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import systems.zlink.contracts.core.RoutingId
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.Received
import systems.zlink.contracts.messaging.ReceivedTesting
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.configuration.ZLinkApplicationJobQueueProfile
import systems.zlink.framework.configuration.ZLinkMessageFlowLogMode
import systems.zlink.framework.kotlin.ZLinkCoroutineSuspendHandlerInvoker
import systems.zlink.framework.runtime.configuration.ZLinkDispatchOptionsRegistration
import systems.zlink.framework.runtime.diagnostics.ZLinkDispatchErrorReporter
import systems.zlink.framework.runtime.diagnostics.ZLinkMessageFlowTracer
import systems.zlink.framework.runtime.diagnostics.ZLinkTelemetryTestFence
import systems.zlink.framework.runtime.internal.configuration.ZLinkCodecRegistration
import systems.zlink.framework.runtime.internal.dispatch.ZLinkApplicationJobQueue
import systems.zlink.framework.runtime.internal.handlers.ZLinkHandlerActivator
import systems.zlink.framework.runtime.internal.service.ZLinkRecordCodec
import systems.zlink.framework.runtime.messaging.ZLinkChannelEnvelope
import systems.zlink.framework.runtime.messaging.ZLinkJsonMessageSerializer
import systems.zlink.internal.ContractAccess
import zlink.framework.channel.v1.ChannelHeaderV1

/**
 * Verifies a Kotlin suspend request handler passes through the ClientServer deferred-parse direct
 * Received/Permit/lock-free-drain path (C11+C10+C13).
 */
class KotlinClientServerDeferredParseTest {
    @Test
    fun kotlinSuspendHandlerRunsThroughDirectReceivedAndDeferredParsePath() {
        Executors.newFixedThreadPool(2).use { workers ->
            ZLinkApplicationJobQueue(
                    ZLinkApplicationJobQueueProfile.BALANCED,
                    OptionalLong.of(8),
                    ZLinkApplicationJobQueue.ProcessorCandidates(2, null, null, 2),
                )
                .use { queue ->
                    val options = ZLinkDispatchOptionsRegistration()
                    options.messageFlow(ZLinkMessageFlowLogMode.NORMAL)
                    val errors =
                        ZLinkDispatchErrorReporter(
                            options,
                            ZLinkHandlerActivator.reflection(),
                            Runnable::run,
                        )
                    val reporter = ZLinkChannelDispatchReporter(errors, ZLinkCodecRegistration())
                    val registry = ZLinkChannelDispatchRegistry(workers, workers, 2)
                    val method =
                        SuspendingEchoHandler::class.java.methods.single { it.name == "handle" }
                    val registration =
                        ChannelRequestHandlerRegistration(
                            SuspendingEchoHandler::class.java,
                            method,
                            SamplePayload::class.java,
                            SamplePayload::class.java,
                            "SuspendEcho",
                            listOf(ZLinkCoroutineSuspendHandlerInvoker(Dispatchers.Unconfined)),
                        )
                    registry.registerClientServer(
                        "orders",
                        mapOf(),
                        mapOf("SuspendEcho" to registration),
                    )
                    SuspendingEchoHandler.queue = queue
                    SuspendingEchoHandler.firstEntered = CompletableFuture()
                    SuspendingEchoHandler.suspended = AtomicReference()
                    val invoker =
                        ZLinkChannelHandlerInvoker(
                            ZLinkJsonMessageSerializer(),
                            ZLinkCodecRegistration(),
                            ZLinkHandlerActivator.reflection(),
                            workers,
                            listOf(),
                        )
                    val dispatcher =
                        ZLinkChannelMessageDispatcher(registry, invoker, reporter, errors.flow())

                    val firstReply = CompletableFuture<String>()
                    val secondReply = CompletableFuture<String>()
                    val first =
                        singlePartRequest(
                            encodedRequest("orders", "SuspendEcho", "first", "corr-k1")
                        ) { parts ->
                            firstReply.complete(decodeReplyText(parts))
                        }
                    val second =
                        singlePartRequest(
                            encodedRequest("orders", "SuspendEcho", "second", "corr-k2")
                        ) { parts ->
                            secondReply.complete(decodeReplyText(parts))
                        }

                    val p1 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)
                    assertTrue(dispatcher.dispatchClientServerRaw("orders", first, p1))
                    SuspendingEchoHandler.firstEntered.get(5, TimeUnit.SECONDS)

                    // Second request completes while the first Kotlin suspend handler is suspended.
                    val p2 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)
                    assertTrue(dispatcher.dispatchClientServerRaw("orders", second, p2))
                    assertEquals("second", secondReply.get(5, TimeUnit.SECONDS))
                    assertFalse(firstReply.isDone)

                    // Resume first suspend handler.
                    checkNotNull(SuspendingEchoHandler.suspended.getAndSet(null)).resume(Unit)
                    assertEquals("first", firstReply.get(5, TimeUnit.SECONDS))

                    val failureLogs = mutableListOf<String>()
                    val collector =
                        object : Handler() {
                            override fun publish(record: LogRecord) {
                                val message = record.message
                                if (message?.contains("event_id=zlink.dispatch_error") == true) {
                                    failureLogs.add(message)
                                }
                            }

                            override fun flush() = Unit

                            override fun close() = Unit
                        }
                    val logger = Logger.getLogger(ZLinkMessageFlowTracer::class.java.name)
                    val previousLevel = logger.level
                    ZLinkTelemetryTestFence.awaitIdle()
                    logger.level = Level.ALL
                    logger.addHandler(collector)
                    try {
                        val errorReply = CompletableFuture<Pair<String?, String?>>()
                        val failed =
                            singlePartRequest(
                                encodedRequest("orders", "SuspendEcho", "fail", "corr-k3")
                            ) { parts ->
                                val header =
                                    ZLinkChannelEnvelope.decodeRecord(
                                            ZLinkRecordCodec.messages(parts),
                                            false,
                                        )
                                        .header()
                                errorReply.complete(header.errorCode() to header.errorMessage())
                                parts.forEach(Message::close)
                            }
                        val p3 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)
                        assertTrue(dispatcher.dispatchClientServerRaw("orders", failed, p3))
                        assertEquals(
                            "internal_failure" to "The request failed.",
                            errorReply.get(5, TimeUnit.SECONDS),
                        )
                        ZLinkTelemetryTestFence.awaitIdle()
                        assertTrue(
                            failureLogs.any { it.contains("error_message=kotlin-handler-secret") },
                            failureLogs.toString(),
                        )
                    } finally {
                        logger.removeHandler(collector)
                        logger.level = previousLevel
                    }

                    // Uncorrelatable malformed header does not reply and releases cleanly.
                    val badReplies = AtomicInteger()
                    val badFrame =
                        ZLinkRecordCodec.message(
                            ZLinkRecordCodec.CHANNEL,
                            2,
                            { target -> target.put(byteArrayOf(0xFF.toByte(), 0xFF.toByte())) },
                            0,
                            {},
                        )
                    val bad = singlePartRequest(badFrame) { badReplies.incrementAndGet() }
                    val p3 = queue.acquireBlocking(ZLinkApplicationJobQueue.Origin.REMOTE)
                    assertTrue(dispatcher.dispatchClientServerRaw("orders", bad, p3))

                    registry.sealClosingAdmission()
                    registry.awaitQuiescence().toCompletableFuture().get(5, TimeUnit.SECONDS)
                    assertEquals(0, badReplies.get())
                    assertTrue(ReceivedTesting.isClosed(first))
                    assertTrue(ReceivedTesting.isClosed(second))
                    assertTrue(ReceivedTesting.isClosed(bad))
                    assertEquals(0, queue.snapshot().permitsInUse())
                }
        }
    }

    data class SamplePayload(val text: String = "")

    class SuspendingEchoHandler {
        companion object {
            lateinit var queue: ZLinkApplicationJobQueue
            lateinit var firstEntered: CompletableFuture<Void>
            lateinit var suspended: AtomicReference<Continuation<Unit>?>
        }

        @Suppress("UNUSED_PARAMETER")
        suspend fun handle(request: SamplePayload, context: ZLinkMessageContext?): SamplePayload {
            if (request.text == "fail") throw IllegalStateException("kotlin-handler-secret")
            if (request.text == "first") {
                assertEquals(0, queue.snapshot().permitsInUse())
                suspendCoroutine<Unit> {
                    suspended.set(it)
                    firstEntered.complete(null)
                }
            }
            return request
        }
    }

    private fun encodedRequest(
        channel: String,
        packetName: String,
        text: String,
        correlationId: String,
    ): Message {
        val head =
            ChannelHeaderV1.ChannelHeader.newBuilder()
                .setKindValue(ZLinkChannelEnvelope.KIND_REQUEST)
                .setChannelName(channel)
                .setMessageName(packetName)
                .setContentType(ZLinkChannelEnvelope.DEFAULT_CONTENT_TYPE)
                .setCorrelationId(correlationId)
                .build()
                .toByteArray()
        val body = "{\"text\":\"$text\"}".toByteArray(StandardCharsets.UTF_8)
        return ZLinkRecordCodec.message(
            ZLinkRecordCodec.CHANNEL,
            head.size,
            { target -> target.put(head) },
            body.size,
            { target -> target.put(body) },
        )
    }

    private fun singlePartRequest(part: Message, reply: (List<Message>) -> Unit): Received {
        val rec = Received()
        ContractAccess.receivedPopulateRoutedSinglePart(
            rec,
            RoutingId.from("client").toBytes(),
            part,
            1L,
            true,
            { parts, _ -> reply(parts) },
            null,
        )
        ContractAccess.receivedSetReplyTokenOwner(rec, rec)
        return rec
    }

    private fun decodeReplyText(parts: List<Message>): String {
        val ranges = ZLinkRecordCodec.messages(parts)
        val record = ZLinkChannelEnvelope.decodeRecord(ranges, false)
        val json = StandardCharsets.UTF_8.decode(record.payload()).toString()
        val start = json.indexOf(":\"") + 2
        val end = json.indexOf('"', start)
        return json.substring(start, end)
    }
}
