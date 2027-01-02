package MyGame.server;

import MyGame.PingRequest;
import MyGame.PingResponse;

import systems.zlink.framework.ZLinkMessageContext;
import systems.zlink.framework.channels.ZLinkRequestHandler;

import java.util.concurrent.CompletableFuture;
import java.util.concurrent.CompletionStage;

public final class PingHandler implements ZLinkRequestHandler<PingRequest, PingResponse> {
    @Override
    public CompletionStage<PingResponse> handle(PingRequest request, ZLinkMessageContext context) {
        return CompletableFuture.completedFuture(new PingResponse(request.message()));
    }
}
