using Zlink.Framework.Runtime.Backend.Contracts;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Service;

namespace Zlink.Framework.Runtime.Locations;

/// <summary>
/// Chooses the descriptor that supplies the source request owner values when an owner first
/// accepts a request (Location runtime §4.1, §9.3; Session·Actor binding §4): the admitted sender's
/// descriptor with the exact RID and node lifecycle generation whose owner lease passes the
/// Location runtime §4.1 check. Verified values are remembered in <see cref="ZLinkPeerOwnerValues"/>
/// so messages do not read the Store or wait on in-flight refreshes while retained.
/// </summary>
internal sealed class ZLinkRequestSourceFenceResolver(
    IZLinkMeshNodeLocationResolver peers,
    ZLinkOwnerLeaseTracker leases,
    string meshName,
    ZLinkMessageFlowTracer? flow = null,
    Func<ZLinkServiceWireCodec.RequestSourceFence?>? localOwner = null
) : IZLinkBackendRequestSourceAcceptance
{
    public bool UsesRememberedPeerOwners => true;

    public ZLinkServiceWireCodec.RequestSourceFence? TryGetRemembered(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    ) =>
        TryResolveSelf(sourceNodeRid, sourceNodeGeneration)
        ?? leases.PeerOwners.TryGetRemembered(meshName, sourceNodeRid, sourceNodeGeneration);

    /// <summary>
    /// Starts non-blocking verification for a newly admitted peer (Location runtime §4.1) and
    /// observes any failure without making admission wait on the Store.
    /// </summary>
    internal void Prefetch(
        string targetMeshName,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    )
    {
        if (
            string.IsNullOrWhiteSpace(targetMeshName)
            || sourceNodeRid.IsEmpty
            || sourceNodeGeneration == 0
            || TryResolveSelf(sourceNodeRid, sourceNodeGeneration) is not null
        )
            return;
        _ = PrefetchAsync(targetMeshName, sourceNodeRid, sourceNodeGeneration);
    }

    private async Task PrefetchAsync(
        string targetMeshName,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    )
    {
        try
        {
            _ = await leases
                .PeerOwners.ResolveAsync(
                    targetMeshName,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    ReadDescriptorsAsync,
                    leases.ReadOwnerLeaseRawAsync,
                    CancellationToken.None
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (ZLinkStoreLocationResolvers.IsStoreCommunicationFailure(error))
        {
            TraceCommunicationFailure(sourceNodeRid, targetMeshName, error);
        }
        catch (Exception error)
        {
            ZLinkFrameworkDebugLog.TaskFailure("peer-owner-prefetch", error);
        }
    }

    public async ValueTask<ZLinkServiceWireCodec.RequestSourceFence?> AcceptAsync(
        ZLinkServiceWireCodec.RequestSourceFence? polled,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    )
    {
        _ = polled;
        if (sourceNodeRid.IsEmpty || sourceNodeGeneration == 0)
            return null;
        if (TryResolveSelf(sourceNodeRid, sourceNodeGeneration) is { } self)
            return self;
        try
        {
            return await leases
                .PeerOwners.ResolveAsync(
                    meshName,
                    sourceNodeRid,
                    sourceNodeGeneration,
                    ReadDescriptorsAsync,
                    leases.ReadOwnerLeaseRawAsync,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
            when (!cancellationToken.IsCancellationRequested
                && ZLinkStoreLocationResolvers.IsStoreCommunicationFailure(error)
            )
        {
            TraceCommunicationFailure(sourceNodeRid, meshName, error);
            return null;
        }
    }

    private ZLinkServiceWireCodec.RequestSourceFence? TryResolveSelf(
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration
    ) =>
        localOwner?.Invoke() is { } local
        && local.NodeRid == sourceNodeRid
        && local.NodeGeneration == sourceNodeGeneration
            ? local
            : null;

    private void TraceCommunicationFailure(
        RoutingId sourceNodeRid,
        string targetMeshName,
        Exception error
    )
    {
        if (flow?.DispatchErrorsEnabled == true)
            flow.TraceDispatchError(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.Node,
                    ZLinkDispatchMessageKind.Request,
                    ZLinkDispatchErrorReason.StaleTarget,
                    ZLinkDispatchErrorAction.ReplyError,
                    null,
                    SourceRid: sourceNodeRid.ToString(),
                    Exception: error.InnerException ?? error,
                    MeshName: targetMeshName
                )
            );
    }

    private ValueTask<IReadOnlyList<ZLinkMeshNodeDescriptor>> ReadDescriptorsAsync(
        string targetMeshName,
        CancellationToken cancellationToken
    ) =>
        peers is ZLinkStoreLocationResolvers storeResolvers
            ? storeResolvers.ReadAllMeshNodesRawAsync(targetMeshName, cancellationToken)
            : peers.ListLiveMeshNodesAsync(targetMeshName, cancellationToken);

    /// <summary>Accepts a request on <paramref name="node"/> or ends it Unavailable.</summary>
    internal static async ValueTask<ZLinkServiceWireCodec.RequestSourceFence> AcceptOrUnavailableAsync(
        IZLinkBackendSpotNode node,
        RoutingId sourceNodeRid,
        ulong sourceNodeGeneration,
        CancellationToken cancellationToken
    ) =>
        node is IZLinkBackendRequestSourceFenceObserver sources
        && await sources
            .AcceptRequestSourceAsync(sourceNodeRid, sourceNodeGeneration, cancellationToken)
            .ConfigureAwait(false)
            is { } source
            ? source
            : throw Unavailable(sourceNodeRid);

    /// <summary>
    /// With a Location Store, a request the dispatch pump accepted without source owner values
    /// is not accepted: it is not captured or dispatched and ends Unavailable.
    /// </summary>
    internal static bool LacksRecordedSource(
        ZLinkFrameworkRuntime runtime,
        ZLinkServiceWireCodec.RequestSourceFence? recorded
    ) => recorded is null && runtime.Registration.Locations.ResolveStore() is not null;

    internal static ZLinkFrameworkException Unavailable(RoutingId? sourceNodeRid) =>
        new(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Request source '{sourceNodeRid}' has no live MeshNode descriptor.",
            retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
        );
}
