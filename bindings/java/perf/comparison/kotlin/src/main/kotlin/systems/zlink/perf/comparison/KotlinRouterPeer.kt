// SPDX-License-Identifier: MPL-2.0
package systems.zlink.perf.comparison

import java.time.Duration
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.Received
import systems.zlink.contracts.sockets.RecvFlags
import systems.zlink.perf.comparison.Comparison.EchoRequest

private val RECEIVE_FOREVER = Duration.ofMillis(-1)

internal fun runRouterPeer(mode: String, size: Int, runId: String, cell: String) {
    Comparison.createContext().use { context ->
        context.createRouterSocket().use { socket ->
            socket.options().recvTimeout(RECEIVE_FOREVER)
            Received().use { envelope ->
                socket.bind("tcp://127.0.0.1:*")
                val ready = Comparison.runtime()
                ready["endpoint"] = socket.options().lastEndpoint()
                Comparison.print(ready)
                val window = Comparison.PeerWindow(size, runId)
                val payload = Comparison.payload(size)
                while (socket.recv(envelope, RecvFlags.NONE)) {
                    val received = if (mode == "request") System.nanoTime().toString() else ""
                    val body = envelope.singlePartOrThrow().data()
                    val token = envelope.replyToken().orElse(null)
                    if (body.firstOrNull() == '!'.code.toByte()) {
                        val rid = envelope.getRoutingId().orElseThrow()
                        val capability = checkNotNull(token)
                        window.control(
                            body.toString(Charsets.UTF_8),
                            {
                                Message.from("OK").use { ok ->
                                    socket.reply(rid, capability).message(ok).submit()
                                }
                            },
                        )
                    } else {
                        check((token != null) == (mode == "request")) {
                            "unexpected workload operation kind"
                        }
                        val request = Comparison.JSON.readValue(body, EchoRequest::class.java)
                        request.validate(window.runId, cell, window.phase, window.streams, payload)
                        window.validated()
                        if (token != null) {
                            val reply = request.reply(received, "binding-kotlin-monotonic")
                            Message.from(Comparison.JSON.writeValueAsBytes(reply)).use { echo ->
                                socket
                                    .reply(envelope.getRoutingId().orElseThrow(), token)
                                    .message(echo)
                                    .submit()
                            }
                        }
                    }
                    val result = window.settle(socket.options()::sendHwm, context)
                    if (result != null) {
                        Comparison.print(result)
                        return
                    }
                }
                error("target receive ended before stop")
            }
        }
    }
}
