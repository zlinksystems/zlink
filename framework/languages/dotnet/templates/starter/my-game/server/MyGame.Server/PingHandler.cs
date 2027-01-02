using MyGame.Shared;
using Zlink.Framework.Contracts.Handlers;

namespace MyGame.Server;

public sealed class PingHandler : IZLinkRequestHandler<PingRequest, PingResponse>
{
    public ValueTask<PingResponse> HandleAsync(
        PingRequest request,
        IZLinkMessageContext context,
        CancellationToken cancellationToken
    ) => ValueTask.FromResult(new PingResponse(request.Message));
}
