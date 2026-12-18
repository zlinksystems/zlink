// 자립형 가이드 예제: STREAM 소켓의 PACKET 수신 모드로 프레임을 받아 에코한다.
//   bindings/java/gradlew -p bindings/java :kotlin-samples:runStreamPacketCallbackSample --no-daemon
package systems.zlink.samples

import systems.zlink.contracts.core.Zlink
import systems.zlink.contracts.eventing.MonitorEventType
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.StreamPacket
import systems.zlink.contracts.sockets.RecvFlags
import systems.zlink.contracts.sockets.StreamRecvMode
import java.nio.charset.StandardCharsets

private fun frameBytes(body: ByteArray): ByteArray {
    val frame = ByteArray(6 + body.size)
    frame[2] = (body.size ushr 24).toByte()
    frame[3] = (body.size ushr 16).toByte()
    frame[4] = (body.size ushr 8).toByte()
    frame[5] = body.size.toByte()
    System.arraycopy(body, 0, frame, 6, body.size)
    return frame
}

fun main() {
// --8<-- [start:doc]
    SampleSupport.ensureNative()
    val endpoint = SampleSupport.tcpEndpoint()

    Zlink.createContext().use { ctx ->
        ctx.createStreamSocket().use { server ->
            server.monitorOpen(
                MonitorEventType.ACCEPTED,
                MonitorEventType.CONNECTION_READY
            ).use { monitor ->
                server.options().recvMode(StreamRecvMode.PACKET)
                server.bind(endpoint)
                SampleSupport.connectRawTcp(endpoint).use { rawClient ->
                    SampleSupport.waitStreamConnected(monitor)

                    val payload = SampleSupport.STREAM_PAYLOAD.toByteArray(StandardCharsets.UTF_8)
                    val frame = frameBytes(payload)
                    SampleSupport.sendRawTcp(rawClient, frame)

                    StreamPacket().use { packet ->
                        check(server.recvPacket(packet, RecvFlags.NONE)) { "missing stream packet" }
                        val routingId = packet.routingId().orElseThrow()
                        val value = packet.body().toUtf8String()
                        check(SampleSupport.STREAM_PAYLOAD == value) { "unexpected stream payload" }
                        Message.from(frameBytes(value.toByteArray(StandardCharsets.UTF_8))).use { reply ->
                            server.send(routingId).message(reply).submit().admitted().toCompletableFuture().join()
                        }
                    }

                    val echoedFrame = SampleSupport.recvExactRawTcp(rawClient, frame.size)
                    val echoed = String(
                        echoedFrame.copyOfRange(6, echoedFrame.size),
                        StandardCharsets.UTF_8
                    )
                    check(SampleSupport.STREAM_PAYLOAD == echoed) { "unexpected stream echo: $echoed" }
                    println(
                        "[stream/packet-callback] send: \"${SampleSupport.STREAM_PAYLOAD}\"" +
                            " -> recv: \"$echoed\""
                    )
                }
            }
        }
    }
// --8<-- [end:doc]
}
