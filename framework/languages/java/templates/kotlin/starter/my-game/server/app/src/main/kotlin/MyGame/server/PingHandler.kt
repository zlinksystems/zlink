package MyGame.server

import MyGame.PingRequest
import MyGame.PingResponse
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CompletionStage
import systems.zlink.framework.ZLinkMessageContext
import systems.zlink.framework.channels.ZLinkRequestHandler

class PingHandler : ZLinkRequestHandler<PingRequest, PingResponse> {
    override fun handle(
        request: PingRequest,
        context: ZLinkMessageContext,
    ): CompletionStage<PingResponse> =
        CompletableFuture.completedFuture(PingResponse(request.message))
}
