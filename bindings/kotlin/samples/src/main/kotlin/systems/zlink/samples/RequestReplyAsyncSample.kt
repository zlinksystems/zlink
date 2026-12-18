// 자립형 가이드 예제: DEALER → ROUTER 비동기 요청/응답 (CompletableFuture).
//   bindings/java/gradlew -p bindings/java :kotlin-samples:runRequestReplyAsyncSample --no-daemon
package systems.zlink.samples

import kotlinx.coroutines.future.await
import kotlinx.coroutines.runBlocking
import systems.zlink.contracts.core.RoutingId
import systems.zlink.contracts.core.Zlink
import systems.zlink.contracts.eventing.MonitorEventType
import systems.zlink.contracts.eventing.PollEventFlags
import systems.zlink.contracts.eventing.PollEvents
import systems.zlink.contracts.messaging.Message
import systems.zlink.contracts.messaging.Received
import systems.zlink.contracts.sockets.RecvFlags
import java.time.Duration
import java.util.concurrent.CompletableFuture

fun main() = runBlocking {
// --8<-- [start:doc]
    SampleSupport.ensureNative()
    val endpoint = SampleSupport.tcpEndpoint()

    Zlink.createContext().use { ctx ->
        ctx.createRouterSocket().use { routerSocket ->
            ctx.createDealerSocket().use { dealerSocket ->
                routerSocket.monitorOpen(MonitorEventType.CONNECTION_READY).use { routerMonitor ->
                    dealerSocket.monitorOpen(MonitorEventType.CONNECTION_READY).use { dealerMonitor ->
                        dealerSocket.setRoutingId(RoutingId.from("request-reply-client".toByteArray()))
                        routerSocket.bind(endpoint)
                        dealerSocket.connect(endpoint)
                        SampleSupport.waitConnected(routerMonitor, dealerMonitor)

                        val replyHandled = CompletableFuture<Void>()

                        val routerThread = Thread({
                            try {
                                Received().use { received ->
                                    routerSocket.recv(received, RecvFlags.NONE)
                                    val request = SampleSupport.singleUtf8(received)
                                    check(SampleSupport.DEALER_REQUEST == request) { "unexpected request: $request" }
                                    check(received.replyToken().isPresent) { "missing reply token" }
                                    Message.from(SampleSupport.DEALER_REPLY).use { reply ->
                                        received.reply().message(reply).submit()
                                    }
                                }
                                replyHandled.complete(null)
                            } catch (error: Throwable) {
                                replyHandled.completeExceptionally(error)
                                throw error
                            }
                        }, "request-reply-async-router")
                        routerThread.start()

                        Zlink.createPoller().use { completionPoller ->
                            completionPoller.add(dealerSocket, 1, PollEventFlags.POLLCOMPLETION)
                            val roundTrip = Message.from(SampleSupport.DEALER_REQUEST).use { request ->
                                dealerSocket.request()
                                    .message(request)
                                    .timeout(Duration.ofSeconds(2))
                                    .submit().reply().toCompletableFuture()
                            }
                            val completionEvents = PollEvents(1)
                            while (!roundTrip.isDone) {
                                completionPoller.wait(completionEvents, Duration.ofSeconds(2))
                            }
                            val reply = roundTrip.await()
                            try {
                                val value = reply[0].toUtf8String()
                                check(SampleSupport.DEALER_REPLY == value) { "unexpected reply: $value" }
                            } finally {
                                Message.closeAll(reply)
                            }
                        }

                        replyHandled.await()
                        println(
                            "[dealer-router/request-reply/async] send: \"${SampleSupport.DEALER_REQUEST}\"" +
                                " -> recv: \"${SampleSupport.DEALER_REPLY}\""
                        )
                    }
                }
            }
        }
    }
// --8<-- [end:doc]
}
