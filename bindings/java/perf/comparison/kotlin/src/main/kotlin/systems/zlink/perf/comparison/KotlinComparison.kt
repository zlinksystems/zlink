package systems.zlink.perf.comparison

import com.fasterxml.jackson.module.kotlin.jacksonObjectMapper
import java.nio.charset.StandardCharsets
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.asCoroutineDispatcher
import kotlinx.coroutines.cancelAndJoin
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.future.await
import kotlinx.coroutines.joinAll
import kotlinx.coroutines.launch
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.yield
import systems.zlink.contracts.core.Zlink
import systems.zlink.contracts.errors.ZlinkRecvException
import systems.zlink.contracts.eventing.PollEventFlags
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.StreamPacket
import systems.zlink.contracts.sockets.RecvFlags
import systems.zlink.contracts.sockets.RecvResult
import systems.zlink.contracts.sockets.StreamRecvMode
import systems.zlink.contracts.sockets.StreamSocket
import systems.zlink.perf.PerfSocketPollSet

private val mapper = jacksonObjectMapper()
private const val NANOS_PER_SECOND = 1_000_000_000L
private const val READY_TIMEOUT_MS = 10_000L // PerfArgs multi connect-ready default.
// bindings/cpp/perf/multi/common/perf_stream_frame.hpp:14 (stream_poll_interval).
private const val STREAM_POLL_INTERVAL_MS = 10

private fun loadedCoreFile(): String =
    Files.readAllLines(Path.of("/proc/self/maps"))
        .map { it.substringAfterLast(' ') }
        .filter { Path.of(it).fileName.toString().startsWith("libzlink.so") }
        .distinct()
        .single()

private data class Cell(
    val mode: String,
    val payloadSize: Int,
    val concurrency: Int,
    val warmupSeconds: Int,
    val durationSeconds: Int,
    val drainTimeoutMs: Int,
)

private data class EchoRequest(
    val runId: String,
    val cellId: String,
    val resetSeq: String,
    val phase: String,
    val clientId: Int,
    val sequence: String,
    val correlationId: String,
    val sentTicks: String,
    val clockDomainId: String,
    val returnSpotId: String?,
    val returnChannel: String?,
    val payload: String,
)

private data class EchoReply(
    val runId: String,
    val cellId: String,
    val resetSeq: String,
    val phase: String,
    val clientId: Int,
    val sequence: String,
    val correlationId: String,
    val receivedTicks: String,
    val clockDomainId: String,
    val payload: String,
)

private fun parse(args: Array<String>): Cell {
    require(args.size == 6) {
        "usage: MODE PAYLOAD_SIZE CONCURRENCY WARMUP_SECONDS DURATION_SECONDS DRAIN_TIMEOUT_MS"
    }
    val cell =
        Cell(
            args[0],
            args[1].toInt(),
            args[2].toInt(),
            args[3].toInt(),
            args[4].toInt(),
            args[5].toInt(),
        )
    require(cell.mode == "send" || cell.mode == "request")
    require(cell.payloadSize == 1024 || cell.payloadSize == 4096)
    require(
        cell.concurrency > 0 &&
            cell.warmupSeconds >= 0 &&
            cell.durationSeconds > 0 &&
            cell.drainTimeoutMs > 0
    )
    return cell
}

private fun payload(size: Int): String =
    Base64.getEncoder()
        .encodeToString(ByteArray(size) { i -> ((31 * i + 17 * (i / 251) + 29) and 0xff).toByte() })

private fun receive(socket: StreamSocket, packet: StreamPacket): Boolean =
    try {
        socket.recvPacket(packet, RecvFlags.DONT_WAIT)
    } catch (error: ZlinkRecvException) {
        if (error.result == RecvResult.NO_DATA || error.result == RecvResult.BUSY) false
        else throw error
    }

private suspend fun ready(socket: StreamSocket): systems.zlink.contracts.core.RoutingId {
    val deadline = System.nanoTime() + TimeUnit.MILLISECONDS.toNanos(READY_TIMEOUT_MS)
    StreamPacket().use { packet ->
        PerfSocketPollSet.fromSockets(
                listOf(socket),
                PollEventFlags.POLLIN,
                PollEventFlags.POLLCOMPLETION,
            )
            .use { poller ->
                while (System.nanoTime() < deadline) {
                    if (receive(socket, packet)) {
                        check(
                            packet
                                .body()
                                .toByteArray()
                                .contentEquals("READY".toByteArray(StandardCharsets.US_ASCII))
                        ) {
                            "invalid STREAM ready packet"
                        }
                        return packet.routingId().orElseThrow()
                    }
                    poller.poll(STREAM_POLL_INTERVAL_MS)
                }
            }
    }
    error("STREAM route not ready")
}

private fun request(
    cell: Cell,
    stream: Int,
    sequence: Long,
    started: Long,
    measureStart: Long,
    body: String,
): EchoRequest =
    EchoRequest(
        runId = "binding-comparison",
        cellId = "${cell.mode}-${cell.payloadSize}",
        resetSeq = if (started >= measureStart) "1" else "0",
        phase = if (started >= measureStart) "measured" else "warmup",
        clientId = stream,
        sequence = sequence.toString(),
        correlationId =
            "${cell.mode}-${cell.payloadSize}/${if (started >= measureStart) "measured" else "warmup"}/$stream/$sequence",
        sentTicks = started.toString(),
        clockDomainId = "binding-kotlin-steady",
        returnSpotId = null,
        returnChannel = null,
        payload = body,
    )

private fun verify(expected: EchoRequest, reply: EchoReply, body: String) {
    check(
        expected.runId == reply.runId &&
            expected.cellId == reply.cellId &&
            expected.resetSeq == reply.resetSeq &&
            expected.phase == reply.phase &&
            expected.clientId == reply.clientId &&
            expected.sequence == reply.sequence &&
            expected.correlationId == reply.correlationId
    ) {
        "echo identity mismatch"
    }
    check(reply.payload == body) { "echo payload mismatch" }
    check(reply.clockDomainId.isNotEmpty()) { "missing peer clock domain" }
    reply.receivedTicks.toLong()
}

private fun frame(body: ByteArray): Message {
    val frame = Message.allocate(6 + body.size)
    frame.writeShortBe(0, 0)
    frame.writeIntBe(2, body.size)
    frame.copyFrom(body, 0, 6, body.size)
    return frame
}

private suspend fun run(cell: Cell): Map<String, Any> {
    val jsonPayload = payload(cell.payloadSize)
    val drainMs = cell.drainTimeoutMs.toLong()
    Zlink.createContext().use { context ->
        context.createStreamSocket().use { socket ->
            socket.options().recvMode(StreamRecvMode.PACKET)
            socket.options().tcpNoDelay(true)
            context.recalculateAutoHwm()
            socket.bind("tcp://127.0.0.1:0")
            println(socket.options().lastEndpoint())
            System.out.flush()
            Executors.newSingleThreadExecutor().asCoroutineDispatcher().use { dispatcher ->
                return withContext(dispatcher) {
                    val route = ready(socket)
                    context.recalculateAutoHwm()
                    val sendHwmBytes = socket.options().sendHwm()
                    var measureStart = 0L
                    var measureEnd = 0L
                    lateinit var inflight: InflightWindow
                    var drainDeadline = 0L
                    val pending = mutableMapOf<String, CompletableDeferred<EchoReply>>()
                    var completed = 0L
                    var submitted = 0L
                    var startedStreams = 0
                    var warmupCompleted = 0L
                    var progressCount = 0L
                    var receiving = true
                    PerfSocketPollSet.fromSockets(
                            listOf(socket),
                            PollEventFlags.POLLIN,
                            PollEventFlags.POLLCOMPLETION,
                        )
                        .use { poller ->
                            coroutineScope {
                                val receiver = launch {
                                    StreamPacket().use { packet ->
                                        var workedLast = true
                                        var observedProgress = progressCount
                                        while (receiving || pending.isNotEmpty()) {
                                            if (System.nanoTime() >= drainDeadline)
                                                error("STREAM completion drain timeout")
                                            val streamWorked = progressCount != observedProgress
                                            val readyCount =
                                                poller.poll(
                                                    if (workedLast || streamWorked) 0
                                                    else STREAM_POLL_INTERVAL_MS
                                                )
                                            var didWork = readyCount > 0
                                            if (
                                                cell.mode == "request" &&
                                                    readyCount > 0 &&
                                                    poller.readyHasEventAt(0, PollEventFlags.POLLIN)
                                            ) {
                                                while (receive(socket, packet)) {
                                                    val reply =
                                                        mapper.readValue(
                                                            packet.body().toByteArray(),
                                                            EchoReply::class.java,
                                                        )
                                                    val key = reply.correlationId
                                                    pending.remove(key)?.complete(reply)
                                                        ?: error("unknown echo correlation")
                                                    didWork = true
                                                }
                                            }
                                            workedLast = didWork || streamWorked
                                            observedProgress = progressCount
                                            yield()
                                        }
                                    }
                                }
                                val jobs =
                                    (0 until cell.concurrency).map { stream ->
                                        launch {
                                            var sequence = 0L
                                            while (System.nanoTime() < measureEnd) {
                                                val started = System.nanoTime()
                                                if (sequence == 0L) startedStreams++
                                                val req =
                                                    request(
                                                        cell,
                                                        stream,
                                                        ++sequence,
                                                        started,
                                                        measureStart,
                                                        jsonPayload,
                                                    )
                                                val key = req.correlationId
                                                val reply =
                                                    if (cell.mode == "request")
                                                        CompletableDeferred<EchoReply>().also {
                                                            pending[key] = it
                                                        }
                                                    else null
                                                val bytes = mapper.writeValueAsBytes(req)
                                                progressCount++
                                                submitted++
                                                inflight.change(1, System.nanoTime())
                                                socket
                                                    .send(route)
                                                    .message(frame(bytes))
                                                    .submit()
                                                    .admitted()
                                                    .toCompletableFuture()
                                                    .await()
                                                progressCount++
                                                if (reply != null)
                                                    verify(req, reply.await(), jsonPayload)
                                                val finished = System.nanoTime()
                                                inflight.change(-1, finished)
                                                if (
                                                    started >= measureStart && finished < measureEnd
                                                )
                                                    completed++
                                                else if (started < measureStart) warmupCompleted++
                                                yield()
                                            }
                                        }
                                    }
                                // The single dispatcher starts these jobs after this turn yields.
                                measureStart =
                                    System.nanoTime() + cell.warmupSeconds * NANOS_PER_SECOND
                                measureEnd = measureStart + cell.durationSeconds * NANOS_PER_SECOND
                                inflight = InflightWindow(measureStart, measureEnd)
                                drainDeadline = measureEnd + TimeUnit.MILLISECONDS.toNanos(drainMs)
                                val remainingMs =
                                    ((drainDeadline - System.nanoTime()) / 1_000_000).coerceAtLeast(
                                        1
                                    )
                                withTimeout(remainingMs) { jobs.joinAll() }
                                receiving = false
                                receiver.cancelAndJoin()
                            }
                        }
                    check(completed > 0) { "no measured completions" }
                    check(startedStreams == cell.concurrency) {
                        "requested and started stream counts differ"
                    }
                    mapOf(
                        "mode" to cell.mode,
                        "payloadSize" to cell.payloadSize,
                        "concurrency" to cell.concurrency,
                        "peakInFlight" to startedStreams,
                        "metrics" to inflight.metrics(),
                        "sendHwmBytes" to sendHwmBytes,
                        "warmupSeconds" to cell.warmupSeconds,
                        "durationSeconds" to cell.durationSeconds,
                        "completionBoundary" to
                            if (cell.mode == "send") "send-admission" else "typed-echo",
                        "completed" to completed,
                        "submitted" to submitted,
                        "warmupCompleted" to warmupCompleted,
                        "errors" to 0,
                        "drainTimeoutMs" to drainMs,
                        "loadedCoreFile" to loadedCoreFile(),
                    )
                }
            }
        }
    }
}

fun main(args: Array<String>) {
    val result = kotlinx.coroutines.runBlocking { run(parse(args)) }
    println(mapper.writeValueAsString(result))
}
