using Zlink.Framework.Runtime.Configuration;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotPeerConnector(
    IZLinkBackendSpotNode node,
    ZLinkSpotPeerConnectionSet connections
)
{
    private readonly ZLinkStateLane _lane = new();

    // Manual entry points accept an endpoint straight from the caller (an
    // external boundary per the endpoint notation policy); normalize once
    // here so a differently-notated Disconnect still matches an earlier
    // Connect and set membership stays consistent with the reconciler's
    // already-normalized automatic targets.
    public ValueTask<bool> ConnectPeerAsync(string endpoint, CancellationToken cancellationToken)
    {
        cancellationToken.ThrowIfCancellationRequested();
        endpoint = ZLinkEndpointNotation.Normalize(endpoint);
        return ValueTask.FromResult(
            AwaitStateLane(_lane.RunAsync(() => ConnectPeerManual(endpoint)))
        );
    }

    public ValueTask<bool> ConnectPeerAsync(
        RoutingId peerRid,
        string endpoint,
        CancellationToken cancellationToken
    )
    {
        cancellationToken.ThrowIfCancellationRequested();
        endpoint = ZLinkEndpointNotation.Normalize(endpoint);
        return ValueTask.FromResult(
            AwaitStateLane(_lane.RunAsync(() => ConnectPeerManual(peerRid, endpoint)))
        );
    }

    public void Disconnect(string endpoint)
    {
        DisconnectPeerManual(endpoint);
    }

    public void DisconnectPeerManual(string endpoint)
    {
        endpoint = ZLinkEndpointNotation.Normalize(endpoint);
        AwaitStateLane(_lane.RunAsync(() => DisconnectPeerManualCore(endpoint)));
    }

    public bool ConnectPeerAuto(
        RoutingId? peerRid,
        string endpoint,
        string expectedSecurityIdentity,
        ulong? expectedLifecycleGeneration = null
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var claim = connections.AcquirePeerAuto(peerRid, endpoint);
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"spot_peer_claim peer={ZLinkFrameworkDebugLog.OrAbsent(peerRid)} endpoint={endpoint} kind={claim.Kind} previous={ZLinkFrameworkDebugLog.OrAbsent(claim.PreviousPeerRid)}"
                );
                if (claim.Kind == ZLinkSpotAutoPeerClaimKind.AlreadyOwned)
                    return true;

                if (claim.Kind == ZLinkSpotAutoPeerClaimKind.Replaced)
                {
                    try
                    {
                        node.DisconnectPeer(endpoint);
                    }
                    catch
                    {
                        connections.RestorePeerAuto(endpoint, claim.PreviousPeerRid);
                        throw;
                    }
                }
                try
                {
                    var accepted = peerRid is { Size: > 0 } rid
                        ? node.TryConnectPeerAuto(
                            rid,
                            endpoint,
                            expectedSecurityIdentity,
                            expectedLifecycleGeneration
                        )
                        : node.TryConnectPeerAuto(
                            null,
                            endpoint,
                            ZLinkServiceSecurityIdentity.Plaintext,
                            null
                        );
                    if (accepted)
                        return true;

                    connections.RollbackPeerAuto(endpoint);
                    return false;
                }
                catch
                {
                    // A failed replacement leaves no physical connection that
                    // the old target can safely reuse. Remove the claim so the
                    // reconciler retries the currently desired target.
                    connections.RollbackPeerAuto(endpoint);
                    throw;
                }
            })
        );
    }

    public bool DisconnectPeerAuto(string endpoint) => DisconnectPeerAuto(peerRid: null, endpoint);

    public bool DisconnectPeerAuto(RoutingId? peerRid, string endpoint)
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                var result = DisconnectAuto(
                    peerRid,
                    endpoint,
                    () => connections.RemovePeerAuto(peerRid, endpoint),
                    () => connections.RestorePeerAuto(endpoint, peerRid)
                );
                ZLinkFrameworkDebugLog.SpotDiscovery(
                    $"spot_peer_release peer={ZLinkFrameworkDebugLog.OrAbsent(peerRid)} endpoint={endpoint} result={result}"
                );
                return result;
            })
        );
    }

    public bool DisconnectPeerBeforeAdmission(
        RoutingId peerRid,
        string endpoint,
        ulong lifecycleGeneration
    )
    {
        return AwaitStateLane(
            _lane.RunAsync(() =>
            {
                return node.DisconnectPeerBeforeAdmission(peerRid, endpoint, lifecycleGeneration);
            })
        );
    }

    private bool ConnectPeerManual(string endpoint)
    {
        if (!connections.TryAddPeerManual(endpoint))
            return false;
        try
        {
            ConnectPeer(endpoint);
        }
        catch
        {
            connections.RollbackPeerManual(endpoint);
            throw;
        }
        return true;
    }

    private bool ConnectPeerManual(RoutingId peerRid, string endpoint)
    {
        if (!connections.TryAddPeerManual(endpoint))
            return false;
        try
        {
            ConnectPeer(peerRid, endpoint, ZLinkServiceSecurityIdentity.Plaintext);
        }
        catch
        {
            connections.RollbackPeerManual(endpoint);
            throw;
        }
        return true;
    }

    private void DisconnectPeerManualCore(string endpoint)
    {
        if (!connections.RemovePeerManual(endpoint))
            return;
        try
        {
            node.DisconnectPeer(endpoint);
        }
        catch (Exception error)
        {
            _ = connections.TryAddPeerManual(endpoint);
            if (error is not ZlinkException)
                throw;
        }
    }

    private bool DisconnectAuto(
        RoutingId? peerRid,
        string endpoint,
        Func<bool> release,
        Action restore
    )
    {
        var released = release();
        // A different auto target may already own the endpoint after a RID
        // replacement. The old physical peer still requires exact cleanup;
        // only an endpoint-only release can return without a transport step.
        if (!released && peerRid is not { Size: > 0 })
            return true;
        var disconnected = false;
        try
        {
            if (peerRid is { Size: > 0 } rid)
                disconnected = DisconnectPeerLifetime(rid, endpoint);
            else
            {
                node.DisconnectPeer(endpoint);
                disconnected = true;
            }
            return disconnected;
        }
        catch (ZlinkException)
        {
            return false;
        }
        finally
        {
            if (released && !disconnected)
                restore();
        }
    }

    private bool DisconnectPeerLifetime(RoutingId peerRid, string endpoint)
    {
        foreach (var peer in node.MeshPeers())
        {
            if (
                peer.RoutingId != peerRid
                || !string.Equals(peer.Endpoint, endpoint, StringComparison.Ordinal)
            )
                continue;

            if (peer.State is MeshPeerState.Admitted or MeshPeerState.Draining)
            {
                node.DisconnectPeerLifetime(peerRid, endpoint, peer.LifecycleGeneration);
                return true;
            }
            return node.DisconnectPeerBeforeAdmission(peerRid, endpoint, peer.LifecycleGeneration);
        }
        return true;
    }

    private void ConnectPeer(string endpoint)
    {
        node.ConnectPeer(endpoint);
    }

    private void ConnectPeer(RoutingId peerRid, string endpoint, string expectedSecurityIdentity)
    {
        node.ConnectPeer(peerRid, endpoint, expectedSecurityIdentity);
    }
}
