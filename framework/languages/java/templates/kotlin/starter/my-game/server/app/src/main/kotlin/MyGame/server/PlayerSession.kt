package MyGame.server

import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import systems.zlink.framework.messaging.ZLinkMessage
import systems.zlink.framework.streams.*

class PlayerSession(private val context: ZLinkSessionContext) : ZLinkSession {
    override fun context(): ZLinkSessionContext = context

    override fun onConnected(): CompletionStage<Void> = CompletableFuture.completedFuture(null)

    override fun onDisconnected(): CompletionStage<Void> = CompletableFuture.completedFuture(null)

    override fun onError(error: ZLinkStreamError): CompletionStage<Void> {
        System.err.println("Session error: ${error.error()}: ${error.message()}")
        return CompletableFuture.completedFuture(null)
    }

    override fun onDispatch(
        dispatch: ZLinkSessionDispatchContext,
        payload: ZLinkMessage,
    ): CompletionStage<Void> =
        CompletableFuture.failedFuture(
            UnsupportedOperationException("No application packets are registered yet.")
        )
}
