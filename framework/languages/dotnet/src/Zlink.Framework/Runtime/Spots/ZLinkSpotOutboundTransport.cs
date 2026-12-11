using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotOutboundTransport(
    IZLinkBackendSpot nativeSpot,
    CancellationToken stopToken
) : IAsyncDisposable
{
    public ValueTask DisposeAsync() => ValueTask.CompletedTask;

    internal void PublishCurrent(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata = default
    )
    {
        nativeSpot.Publish(channelName, topic, parts, SendFlags.None, metadata);
    }

    /// <summary>Performs one non-blocking spot-send admission attempt.
    /// False means that attempt was backpressured; routing failures surface as
    /// framework exceptions.</summary>
    public bool TrySendToSpotOnce(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        Pb.MetadataFrame? metadata = default
    )
    {
        ObserveSpotAuthority(
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
        return ZLinkSubmitFailureMapper.AcceptOrThrow(
            nativeSpot.SendToSpot(
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                parts,
                SendFlags.DontWait,
                metadata
            ),
            $"SPOT '{targetSpotId}' on node '{targetNodeRid}'"
        );
    }

    public async ValueTask<ZLinkOneWaySubmitResult> SendToSpotAsync(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec.InstanceRouteV1Case0? readyRoute =
            null
    )
    {
        try
        {
            ObserveSpotAuthority(
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
            await nativeSpot
                .SendToSpotAsync(
                    targetNodeRid,
                    targetSpotId,
                    targetSpotGeneration,
                    parts,
                    SendFlags.None,
                    cancellationToken,
                    metadata,
                    readyRoute
                )
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Direct Spot send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SendMessageFollowToSpotAsync(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        MeshOperationId operationId,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        byte messageFollowHopCount,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        try
        {
            if (nativeSpot is not IZLinkBackendSpotMessageFollower relay)
                throw new InvalidOperationException(
                    "The Spot backend does not support Message Follow."
                );

            using var terminal = CancellationTokenSource.CreateLinkedTokenSource(
                cancellationToken,
                stopToken
            );
            await relay
                .MessageFollowSendToSpotAsync(
                    targetNodeRid,
                    targetSpotId,
                    targetSpotGeneration,
                    operationId,
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration,
                    messageFollowHopCount,
                    parts,
                    metadata,
                    terminal.Token
                )
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (OperationCanceledException) when (stopToken.IsCancellationRequested)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(failure, "Direct Spot send");
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private void ObserveSpotAuthority(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration
    )
    {
        ZLinkFrameworkDebugLog.SpotDiscovery(
            $"spot_authority_observe target_node={targetNodeRid} spot={targetSpotId} object_gen={targetSpotGeneration} node_gen={targetNodeGeneration} authority_gen={authorityOwnerGeneration} lease_gen={ownerLeaseGeneration}"
        );
        if (
            targetNodeRid == default
            // Node-control routes and Entry Spot routes do not carry a
            // user-Spot object generation. They are fenced by the node and
            // owner generations, while the backend observer requires a
            // positive object generation for a User Spot authority record.
            || targetSpotGeneration == 0
            || targetNodeGeneration == 0
            || authorityOwnerGeneration == 0
            || ownerLeaseGeneration == 0
        )
            return;
        if (nativeSpot is not IZLinkBackendAuthorityObserver observer)
            throw new InvalidOperationException(
                "The Spot backend does not support authority fencing."
            );
        observer.ObserveSpotAuthority(
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration
        );
    }

    public async ValueTask<ZLinkOneWaySubmitResult> SendToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        try
        {
            await nativeSpot
                .SendToChannelAsync(channelName, parts, SendFlags.None, cancellationToken, metadata)
                .ConfigureAwait(false);
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Submitted);
        }
        catch (ZlinkSubmitException failure)
        {
            return ZLinkSubmitFailureMapper.ToOneWayResult(
                failure,
                "Direct Spot send",
                selectOne: true
            );
        }
        catch (ObjectDisposedException)
        {
            return new ZLinkOneWaySubmitResult(ZLinkOneWaySubmitStatus.Shutdown);
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    public async ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        try
        {
            return await nativeSpot
                .RequestToChannelAsync(
                    channelName,
                    parts,
                    SendFlags.None,
                    timeout,
                    cancellationToken,
                    metadata,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            var mapped = ZLinkRequestFailureMapper.CreateSubmitException(
                failure,
                $"Channel request to '{channelName}'",
                selectOne: true
            );
            if (ReferenceEquals(mapped, failure))
                throw;
            throw mapped;
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    public async ValueTask<ZLinkBackendRouteReceived> RequestToSpotAsync(
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Systems.Zlink.Framework.Runtime.Protocol.ServiceWireCodec.InstanceRouteV1Case0? readyRoute =
            null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        try
        {
            ObserveSpotAuthority(
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
            return await nativeSpot
                .RequestToSpotAsync(
                    targetNodeRid,
                    targetSpotId,
                    targetSpotGeneration,
                    parts,
                    SendFlags.None,
                    timeout,
                    cancellationToken,
                    metadata,
                    readyRoute,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (Exception failure)
        {
            var mapped = ZLinkRequestFailureMapper.CreateSubmitException(
                failure,
                $"SPOT request to '{targetSpotId}' on node '{targetNodeRid}'"
            );
            if (ReferenceEquals(mapped, failure))
                throw;
            throw mapped;
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }
}
