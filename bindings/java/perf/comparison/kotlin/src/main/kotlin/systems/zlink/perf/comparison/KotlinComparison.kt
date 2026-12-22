// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison

import java.time.Duration
import java.util.concurrent.CompletionStage
import java.util.concurrent.Executors
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong
import java.util.concurrent.atomic.AtomicReference
import kotlinx.coroutines.CompletableDeferred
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
import systems.zlink.contracts.messaging.RequestSubmission
import systems.zlink.contracts.sockets.DealerSocket
import systems.zlink.perf.comparison.Comparison.EchoReply
import systems.zlink.perf.comparison.Comparison.StreamRequest

private val POLL_WAIT = Duration.ofMillis(10)
private const val CLOCK = "binding-kotlin-monotonic"

private data class Window(
    val completed: Long,
    val seconds: Double,
    val appliedHwm: Long,
    val cpuSeconds: Double,
    val metrics: Map<String, Any>,
)

internal data class PendingOperation(
    val admitted: CompletionStage<Void>,
    val reply: CompletionStage<List<Message>>?,
)

internal data class WindowResult(val completed: Long, val peak: Int, val metrics: Map<String, Any>)

fun main(args: Array<String>) {
    val runIdIndex = if (args.size == 5) 2 else 7
    require(
        (args.size == 5 || args.size == 9) &&
            args[runIdIndex].isNotBlank() &&
            args[runIdIndex + 1].isNotBlank()
    ) {
        "expected target workload arguments with run and cell IDs and a handling, " +
            "or source workload arguments with run and cell IDs"
    }
    when (args.size) {
        5 -> runRouterPeer(args[0], args[1].toInt(), args[2], args[3], args[4])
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
                                val start = System.nanoTime()
                                val end = start + Duration.ofSeconds(span.toLong()).toNanos()
                                val cpuSeconds = Comparison.cpuSecondsUntil(end)
                                val appliedHwm =
                                    context.coreHwmBudgetSnapshot().totalAppliedHwmBytes()
                                val isRequest = mode == "request"
                                val result =
                                    withTimeout(span * 1000L + timeoutMs) {
                                        runWindow(
                                            cell,
                                            phase,
                                            start,
                                            end,
                                            timeout,
                                            streamRequests,
                                            sequences,
                                            submitted,
                                            { body, limit ->
                                                Message.from(body).use { part ->
                                                    if (isRequest) {
                                                        val pending =
                                                            submitRequest(socket, part, limit)
                                                        PendingOperation(
                                                            pending.admitted(),
                                                            pending.reply(),
                                                        )
                                                    } else {
                                                        PendingOperation(
                                                            socket
                                                                .send()
                                                                .message(part)
                                                                .submit()
                                                                .admitted(),
                                                            null,
                                                        )
                                                    }
                                                }
                                            },
                                        )
                                    }
                                peak = maxOf(peak, result.peak)
                                return Window(
                                    result.completed,
                                    (end - start) / 1e9,
                                    appliedHwm,
                                    cpuSeconds.await(),
                                    result.metrics,
                                )
                            }

                            barrier("!start $runId $streams")
                            window("warmup", warmup)
                            barrier("!reset ${submitted.get()}")
                            val measured = window("measured", duration)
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
                                    measured.completed,
                                    peak,
                                    measured.seconds,
                                    socket.options().sendHwm(),
                                    measured.appliedHwm,
                                    measured.cpuSeconds,
                                    measured.metrics,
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

internal suspend fun runWindow(
    cell: String,
    phase: String,
    start: Long,
    end: Long,
    timeout: Duration,
    streamRequests: Array<StreamRequest>,
    sequences: LongArray,
    submitted: AtomicLong,
    submit: (ByteArray, Duration) -> PendingOperation,
    clock: () -> Long = System::nanoTime,
): WindowResult {
    streamRequests.forEach { Comparison.setPhase(it, phase) }
    val completed = AtomicLong()
    val remaining = AtomicInteger(1)
    val done = CompletableDeferred<Unit>()
    val firstFailure = AtomicReference<Throwable?>(null)
    val depth = InflightWindow(start, end)
    fun recordFailure(error: Throwable) {
        if (firstFailure.compareAndSet(null, error)) {
            done.completeExceptionally(error)
        }
    }
    coroutineScope {
        repeat(streamRequests.size) { stream ->
            launch {
                while (clock() < end && firstFailure.get() == null) {
                    val issued = clock()
                    val dto = streamRequests[stream]
                    val serial = java.lang.Long.toUnsignedString(++sequences[stream])
                    val body = Comparison.encodeOperation(dto, cell, phase, stream, serial, issued)
                    // Capture per-operation identity before admission can release the reused DTO.
                    val expectedCorrelation = dto.correlationId
                    val pending =
                        try {
                            submit(body, timeout)
                        } catch (error: Throwable) {
                            recordFailure(error)
                            throw error
                        }
                    submitted.incrementAndGet()
                    depth.begin(issued)
                    val reply = pending.reply
                    if (reply != null) {
                        remaining.incrementAndGet()
                        reply.whenComplete { parts, error ->
                            var failure: Throwable? = error
                            var terminal = 0L
                            try {
                                if (failure == null) {
                                    try {
                                        check(parts.size == 1) { "expected one reply part" }
                                        val echo =
                                            Comparison.JSON.readValue(
                                                parts.single().data(),
                                                EchoReply::class.java,
                                            )
                                        Comparison.validateReply(
                                            dto,
                                            serial,
                                            expectedCorrelation,
                                            echo,
                                        )
                                        terminal = clock()
                                    } finally {
                                        parts.forEach(Message::close)
                                    }
                                } else {
                                    terminal = clock()
                                }
                            } catch (invalid: Throwable) {
                                terminal = clock()
                                failure = invalid
                            } finally {
                                depth.complete(issued, terminal)
                                if (failure == null && terminal < end) {
                                    completed.incrementAndGet()
                                }
                                if (failure != null) {
                                    recordFailure(failure)
                                }
                                if (remaining.decrementAndGet() == 0) {
                                    done.complete(Unit)
                                }
                            }
                        }
                        pending.admitted.handle { _, _ -> null }.await()
                    } else {
                        val terminal =
                            try {
                                pending.admitted.await()
                                clock()
                            } catch (error: Throwable) {
                                depth.complete(issued, clock())
                                recordFailure(error)
                                throw error
                            }
                        depth.complete(issued, terminal)
                        if (terminal < end) completed.incrementAndGet()
                    }
                    yield()
                }
            }
        }
    }
    if (remaining.decrementAndGet() > 0) {
        done.await()
    }
    firstFailure.get()?.let { throw it }
    return WindowResult(completed.get(), depth.peak(), depth.metrics())
}

private fun submitRequest(
    socket: DealerSocket,
    message: Message,
    timeout: Duration,
): RequestSubmission = socket.request().message(message).timeout(timeout).submit()

private suspend fun <T> request(
    socket: DealerSocket,
    message: Message,
    timeout: Duration,
    decode: (Message) -> T,
): T {
    val pending = submitRequest(socket, message, timeout)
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
