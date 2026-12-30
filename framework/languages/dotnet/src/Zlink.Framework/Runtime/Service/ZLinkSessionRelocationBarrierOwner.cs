using Zlink.Framework.Runtime.Host;
using WireCommand = Zlink.Framework.Runtime.Protocol.ServiceWireV1.ServiceRecord.CommandOneofCase;

namespace Zlink.Framework.Runtime.Service;

internal sealed class ZLinkSessionRelocationBarrierOwner(
    ZLinkFrameworkRuntime runtime,
    string meshName
)
    : ISessionRelocationBarrierTarget
{
    public ValueTask<ZLinkServiceWireCodec.SessionRelocationSealedRecord?> SealAsync(
        ZLinkServiceWireCodec.SessionRelocationSealRecord seal,
        RoutingId authenticatedSourceNodeRid,
        CancellationToken cancellationToken
    )
    {
        if (seal.Coordinator.NodeRid != authenticatedSourceNodeRid)
            throw new InvalidDataException(
                $"Command {(byte)WireCommand.SessionRelocationSeal} coordinator does not match the authenticated source."
            );
        return runtime.SealCanonicalSessionActorRouteAsync(meshName, seal, cancellationToken);
    }

    public ValueTask RouteAsync(
        ZLinkServiceWireCodec.SessionRelocationRouteRecord route,
        ZLinkSessionRelocationAuthenticatedRoute authenticatedRoute,
        CancellationToken cancellationToken
    ) => runtime.RouteCanonicalSessionActorAsync(route, authenticatedRoute, cancellationToken);
}
