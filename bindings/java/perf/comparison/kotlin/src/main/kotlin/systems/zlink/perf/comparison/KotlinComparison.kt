// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison

import java.time.Duration
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicLong
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import systems.zlink.contracts.core.Zlink
import systems.zlink.contracts.eventing.PollEventFlags
import systems.zlink.contracts.eventing.PollEvents
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.sockets.DealerSocket
import systems.zlink.perf.comparison.Comparison.EchoReply

private val POLL_WAIT = Duration.ofMillis(10)
private const val CLOCK = "binding-kotlin-monotonic"

private data class Window(
    val completed: Long,
    val seconds: Double,
    val appliedHwm: Long,
    val metrics: Map<String, Any>,
)

fun main(args: Array<String>) {
    require(
        (args.size == 4 || args.size == 9) &&
            args[args.size - 2].isNotBlank() &&
            args.last().isNotBlank()
    ) {
        "expected target or source workload arguments with run and cell IDs"
    }
    when (args.size) {
        4 -> runRouterPeer(args[0], args[1].toInt(), args[2], args[3])
        else ->
            runBlocking {
                runSource(
                    args[0],
                    args[1].toInt(),
                    args[2].toInt(),
                    args[3].toInt(),
                    args[4].toInt(),
                    args[5].toInt(),
                    args[6],
                    args[7],
                    args[8],
                )
            }
    }
}

private suspend fun runSource(
    mode: String,
    size: Int,
    streams: Int,
    warmup: Int,
    duration: Int,
    timeoutMs: Int,
    endpoint: String,
    runId: String,
    cell: String,
) {
    val payload = Comparison.payload(size)
    val sequences = LongArray(streams)
    val streamRequests =
        Array(streams) { stream -> Comparison.streamRequest(runId, cell, stream, CLOCK, payload) }
    val timeout = Duration.ofMillis(timeoutMs.toLong())
    val submitted = AtomicLong()
    var peak = 0
    Comparison.createContext().use { context ->
        context.createDealerSocket().use { socket ->
            Zlink.createPoller().use { poller ->
                poller.add(socket, 0, PollEventFlags.POLLCOMPLETION)
                val events = PollEvents(1)
                socket.connect(endpoint)
                Comparison.print(Comparison.runtime())
                check(readln() == "START") { "comparison start was not authorized" }
                Executors.newSingleThreadExecutor().asCoroutineDispatcher().use { dispatcher ->
                    withContext(dispatcher) {
                        val progress = launch {
                            var lastSubmitted = -1L
                            var woke = true
                            while (true) {
                                val current = submitted.get()
                                val wait =
                                    if (woke || current != lastSubmitted) Duration.ZERO
                                    else POLL_WAIT
                                lastSubmitted = current
                                woke = poller.wait(events, wait) > 0
                                yield()
                            }
                        }
                        try {
                            suspend fun barrier(text: String) {
                                withTimeout(timeoutMs.toLong()) {
                                    Message.from(text).use { message ->
                                        check(
                                            request(socket, message, timeout) {
                                                it.toUtf8String()
                                            } == "OK"
                                        ) {
                                            "invalid comparison barrier reply"
                                        }
                                    }
                                }
                            }

                            suspend fun window(phase: String, span: Int): Window {
                                streamRequests.forEach { Comparison.setPhase(it, phase) }
                                val completed = AtomicLong()
                                val issuer = if (mode == "send") Dispatchers.IO else dispatcher
                                val start = System.nanoTime()
                                val end = start + Duration.ofSeconds(span.toLong()).toNanos()
                                val appliedHwm =
                                    context.coreHwmBudgetSnapshot().totalAppliedHwmBytes()
                                val depth = InflightWindow(start, end)
                                withTimeout(span * 1000L + timeoutMs) {
                                    coroutineScope {
                                        repeat(streams) { stream ->
                                            launch(issuer) {
                                                while (System.nanoTime() < end) {
                                                    val issued = System.nanoTime()
                                                    val dto = streamRequests[stream]
                                                    val serial =
                                                        java.lang.Long.toUnsignedString(
                                                            ++sequences[stream]
                                                        )
                                                    submitted.incrementAndGet()
                                                    synchronized(depth) { depth.change(1, issued) }
                                                    val terminal =
                                                        Message.from(
                                                                Comparison.encodeOperation(
                                                                    dto,
                                                                    cell,
                                                                    phase,
                                                                    stream,
                                                                    serial,
                                                                    issued,
                                                                )
                                                            )
                                                            .use { part ->
                                                                if (mode == "request") {
                                                                    request(socket, part, timeout) {
                                                                        val echo =
                                                                            Comparison.JSON
                                                                                .readValue(
                                                                                    it.data(),
                                                                                    EchoReply::class
                                                                                        .java,
                                                                                )
                                                                        Comparison.validateReply(
                                                                            dto,
                                                                            echo,
                                                                        )
                                                                        System.nanoTime()
                                                                    }
                                                                } else {
                                                                    socket
                                                                        .send()
                                                                        .message(part)
                                                                        .submit()
                                                                        .admitted()
                                                                        .thenApply {
                                                                            System.nanoTime()
                                                                        }
                                                                        .await()
                                                                }
                                                            }
                                                    if (terminal < end) completed.incrementAndGet()
                                                    synchronized(depth) {
                                                        depth.change(-1, terminal)
                                                    }
                                                    yield()
                                                }
                                            }
                                        }
                                    }
                                }
                                peak = maxOf(peak, depth.peak())
                                return Window(
                                    completed.get(),
                                    (end - start) / 1e9,
                                    appliedHwm,
                                    depth.metrics(),
                                )
                            }

                            barrier("!start $runId $streams")
                            window("warmup", warmup)
                            barrier("!reset ${submitted.get()}")
                            val (completed, measuredSeconds, appliedHwm, metrics) =
                                window("measured", duration)
                            barrier("!stop ${submitted.get()}")
                            Comparison.print(
                                Comparison.sourceResult(
                                    mode,
                                    size,
                                    streams,
                                    warmup,
                                    duration,
                                    timeoutMs,
                                    submitted.get(),
                                    completed,
                                    peak,
                                    measuredSeconds,
                                    socket.options().sendHwm(),
                                    appliedHwm,
                                    metrics,
                                )
                            )
                        } finally {
                            progress.cancelAndJoin()
                        }
                    }
                }
            }
        }
    }
}

private suspend fun <T> request(
    socket: DealerSocket,
    message: Message,
    timeout: Duration,
    decode: (Message) -> T,
): T {
    val pending = socket.request().message(message).timeout(timeout).submit()
    return pending
        .admitted()
        .thenCombine(pending.reply()) { _, parts ->
            try {
                decode(parts.single())
            } finally {
                parts.forEach(Message::close)
            }
        }
        .await()
}
