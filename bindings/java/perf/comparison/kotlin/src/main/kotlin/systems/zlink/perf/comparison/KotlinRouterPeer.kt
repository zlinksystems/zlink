// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison

import java.time.Duration
import kotlinx.coroutines.CoroutineExceptionHandler
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.cancel
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import systems.zlink.contracts.core.Context
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.Received
import systems.zlink.contracts.sockets.RecvFlags
import systems.zlink.contracts.sockets.RouterSocket
import systems.zlink.perf.comparison.Comparison.EchoRequest
import systems.zlink.perf.comparison.Comparison.Handling
import systems.zlink.perf.comparison.Comparison.PeerWindow

private val WAIT_FOREVER = Duration.ofMillis(-1)

internal fun runRouterPeer(mode: String, size: Int, runId: String, cell: String, handling: String) {
    val window = PeerWindow(size, runId, Handling.of(handling))
    val payload = Comparison.payload(size)
    Comparison.createContext().use { context ->
        context.createRouterSocket().use { socket ->
            socket.options().recvTimeout(WAIT_FOREVER)
            socket.options().sendTimeout(WAIT_FOREVER)
            socket.bind("tcp://127.0.0.1:*")
            val ready = Comparison.runtime()
            ready["endpoint"] = socket.options().lastEndpoint()
            Comparison.print(ready)
            try {
                Comparison.print(
                    serve(
                        socket,
                        context,
                        window,
                        { envelope -> handle(socket, mode, cell, payload, window, envelope) },
                        Comparison::endProcess,
                    )
                )
            } catch (error: Throwable) {
                Comparison.endProcess(error)
            }
        }
    }
}

/** Serves one cell and returns the target result once the stop barrier settles. */
internal fun serve(
    socket: RouterSocket,
    context: Context,
    window: PeerWindow,
    handler: (Received) -> Unit,
    workerFailed: (Throwable) -> Unit,
): Map<String, Any?> =
    when (window.handling) {
        Handling.RECEIVE_THREAD -> serveOnReceiveThread(socket, context, window, handler)
        Handling.WORKERS -> serveWithWorkers(socket, context, window, handler, workerFailed)
    }

private fun serveOnReceiveThread(
    socket: RouterSocket,
    context: Context,
    window: PeerWindow,
    handler: (Received) -> Unit,
): Map<String, Any?> {
    val tally = window.tally()
    return Received().use { envelope ->
        var result: Map<String, Any?>? = null
        while (result == null) {
            receive(socket, envelope)
            if (isControl(envelope)) {
                control(socket, window, envelope)
            } else {
                handler(envelope)
                tally.add()
            }
            result = window.settle(socket.options()::sendHwm, context)
        }
        result
    }
}

/**
 * Passes a fixed set of envelopes around: free, received by this thread, handled by a worker
 * coroutine, free again. One thread holds an envelope at a time, and the size of the set is the
 * queue limit. The blocking receive keeps the calling thread; the workers run on
 * [Dispatchers.Default], which has one thread per CPU.
 */
private fun serveWithWorkers(
    socket: RouterSocket,
    context: Context,
    window: PeerWindow,
    handler: (Received) -> Unit,
    workerFailed: (Throwable) -> Unit,
): Map<String, Any?> = runBlocking {
    val limit = window.handling.queueLimit()
    val free = Channel<Received>(limit)
    val work = Channel<Received>(limit)
    repeat(limit) { free.send(Received()) }
    // Not a child of this coroutine: cancellation cannot end its blocking receive, so a failed
    // worker reports to workerFailed instead.
    val workers =
        CoroutineScope(
            Dispatchers.Default + CoroutineExceptionHandler { _, error -> workerFailed(error) }
        )
    repeat(window.handling.workers) {
        val tally = window.tally()
        workers.launch {
            for (envelope in work) {
                handler(envelope)
                tally.add()
                free.send(envelope)
            }
        }
    }
    var result: Map<String, Any?>? = null
    while (result == null) {
        val envelope = free.receive()
        receive(socket, envelope)
        if (isControl(envelope)) {
            awaitFree(free, limit - 1)
            control(socket, window, envelope)
            free.send(envelope)
        } else {
            work.send(envelope)
            if (!window.barrierPending()) continue
            awaitFree(free, limit)
        }
        result = window.settle(socket.options()::sendHwm, context)
    }
    workers.cancel()
    repeat(limit) { free.receive().close() }
    result
}

/** Waits until [count] envelopes are free, so no worker holds one of them. */
private suspend fun awaitFree(free: Channel<Received>, count: Int) {
    val idle = List(count) { free.receive() }
    idle.forEach { free.send(it) }
}

private fun receive(socket: RouterSocket, envelope: Received) {
    check(socket.recv(envelope, RecvFlags.NONE)) { "target receive ended before stop" }
}

private fun isControl(envelope: Received): Boolean {
    val part = envelope.singlePartOrThrow()
    return !part.isEmpty && part.readByte(0) == '!'.code.toByte()
}

private fun control(socket: RouterSocket, window: PeerWindow, envelope: Received) {
    // The barrier can reply after this envelope is reused, so its reply address is taken now.
    val rid = envelope.getRoutingId().orElseThrow()
    val token = envelope.replyToken().orElseThrow()
    window.control(envelope.singlePartOrThrow().toUtf8String()) {
        Message.from("OK").use { ok -> socket.reply(rid, token).message(ok).submit() }
    }
}

/** Parses and validates one workload message and answers a request. */
internal fun handle(
    socket: RouterSocket,
    mode: String,
    cell: String,
    payload: String,
    window: PeerWindow,
    envelope: Received,
) {
    val received = if (mode == "request") System.nanoTime().toString() else ""
    val token = envelope.replyToken().orElse(null)
    check((token != null) == (mode == "request")) { "unexpected workload operation kind" }
    val request =
        Comparison.JSON.readValue(envelope.singlePartOrThrow().data(), EchoRequest::class.java)
    request.validate(window.runId, cell, window.phase, window.streams, payload)
    if (token != null) {
        val reply = request.reply(received, "binding-kotlin-monotonic")
        Message.from(Comparison.JSON.writeValueAsBytes(reply)).use { echo ->
            socket.reply(envelope.getRoutingId().orElseThrow(), token).message(echo).submit()
        }
    }
}
