using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Host;

internal sealed partial class ZLinkFrameworkRuntime
{
    internal ZLinkChannelRuntimeBundle GetPublisherBundle(string channelName)
    {
        return _channels.GetPublisherBundle(GetOrStartState(), channelName);
    }

    internal ZLinkClientServerClientRuntime GetClientServerClientRuntime(string channelName) =>
        _channels.GetClientServerClientRuntime(GetOrStartState(), channelName);

    internal ZLinkClientServerClientRuntime ResolveClientServerClientRuntime(string channelName)
    {
        _ = UsesClientServerClientPath(channelName);
        return GetClientServerClientRuntime(channelName);
    }

    internal bool TryResolveClientServerClientRuntime(
        string channelName,
        out ZLinkClientServerClientRuntime? clientRuntime
    )
    {
        if (!UsesClientServerClientPath(channelName))
        {
            clientRuntime = null;
            return false;
        }

        clientRuntime = GetClientServerClientRuntime(channelName);
        return true;
    }

    internal ValueTask<ZLinkOneWaySubmitResult> SendClientServerChannelAsync(
        string channelName,
        Message record,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken
    )
    {
        ZLinkClientServerClientRuntime clientRuntime;
        try
        {
            clientRuntime = ResolveClientServerClientRuntime(channelName);
        }
        catch
        {
            record.Dispose();
            throw;
        }
        return clientRuntime.SendRecordAsync(record, cancellationToken, outboundDrainingToken);
    }

    internal ValueTask<IReadOnlyList<Message>> RequestClientServerChannelAsync(
        string channelName,
        Message record,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        CancellationToken outboundDrainingToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        ZLinkClientServerClientRuntime clientRuntime;
        try
        {
            clientRuntime = ResolveClientServerClientRuntime(channelName);
        }
        catch
        {
            record.Dispose();
            throw;
        }
        return clientRuntime.RequestRecordAsync(
            record,
            timeout,
            cancellationToken,
            requestAdmission,
            outboundDrainingToken
        );
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SendToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        bool usesClientServerClientPath;
        try
        {
            usesClientServerClientPath = UsesClientServerClientPath(channelName);
        }
        catch
        {
            ZLinkMessageParts.DisposeAll(parts);
            throw;
        }

        if (usesClientServerClientPath)
        {
            ZLinkClientServerClientRuntime clientRuntime;
            try
            {
                clientRuntime = GetClientServerClientRuntime(channelName);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(parts);
                throw;
            }
            return await clientRuntime
                .SendRecordAsync(parts[0], cancellationToken, OutboundDrainingToken)
                .ConfigureAwait(false);
        }

        ZLinkSpotNodeRuntime nodeRuntime;
        try
        {
            nodeRuntime = await ResolveRouteMeshNodeForChannelAsync(channelName)
                .ConfigureAwait(false);
        }
        catch
        {
            ZLinkMessageParts.DisposeAll(parts);
            throw;
        }
        // Capture the packet name before handoff: the transport owns and
        // disposes the parts once submitted (spec 26 §2.1 `sent`).
        var sentPacketName = Flow.Enabled(ZLinkMessageFlowOutcome.Sent)
            ? TryReadEnvelopePacketName(parts)
            : null;
        var result = await nodeRuntime
            .EntryOutbound.SendToChannelAsync(channelName, parts, cancellationToken, metadata)
            .ConfigureAwait(false);
        if (
            result.Status == ZLinkOneWaySubmitStatus.Submitted
            && sentPacketName is not null
            && Flow.Enabled(ZLinkMessageFlowOutcome.Sent)
        )
            Flow.Trace(
                new ZLinkMessageFlowEvent(
                    ZLinkMessageFlowOutcome.Sent,
                    ZLinkDispatchErrorSurface.RouteMeshChannel,
                    ZLinkDispatchMessageKind.Send,
                    sentPacketName,
                    channelName
                )
            );
        return result;
    }

    // Trace-only helper for the outbound `sent` boundary. Callers gate it with
    // Flow.Enabled so an Off/Errors dispatch never decodes the header for tracing.
    internal static string? TryReadEnvelopePacketName(IReadOnlyList<Message> parts)
    {
        try
        {
            return ZLinkEnvelopeCodec.DecodeHeader(parts, validateFlow: false).MessageName;
        }
        catch
        {
            // Malformed envelopes surface through the dispatch path, not tracing.
            return null;
        }
    }

    internal async ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        bool usesClientServerClientPath;
        try
        {
            usesClientServerClientPath = UsesClientServerClientPath(channelName);
        }
        catch
        {
            ZLinkMessageParts.DisposeAll(parts);
            throw;
        }

        if (usesClientServerClientPath)
        {
            ZLinkClientServerClientRuntime clientRuntime;
            try
            {
                clientRuntime = GetClientServerClientRuntime(channelName);
            }
            catch
            {
                ZLinkMessageParts.DisposeAll(parts);
                throw;
            }
            if (parts.Count != 1)
            {
                ZLinkMessageParts.DisposeAll(parts);
                throw new ArgumentException("ClientServer request record must contain one part.");
            }
            var reply = await clientRuntime
                .RequestRecordAsync(
                    parts[0],
                    timeout,
                    cancellationToken,
                    requestAdmission,
                    OutboundDrainingToken
                )
                .ConfigureAwait(false);
            try
            {
                var payload = ZLinkEnvelopeCodec.DecodeChannelRecord(reply);
                return new ZLinkBackendRouteReceived(
                    reply,
                    null,
                    null,
                    null,
                    null,
                    applicationPayloadView: payload
                );
            }
            catch (ZLinkEnvelopeProtocolException error)
            {
                ZLinkMessageParts.DisposeAll(reply);
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    error.Message,
                    innerException: error
                );
            }
        }

        ZLinkSpotNodeRuntime nodeRuntime;
        try
        {
            nodeRuntime = await ResolveRouteMeshNodeForChannelAsync(channelName)
                .ConfigureAwait(false);
        }
        catch
        {
            ZLinkMessageParts.DisposeAll(parts);
            throw;
        }
        if (Flow.Enabled(ZLinkMessageFlowOutcome.Sent))
        {
            var header = TryReadEnvelopeHeaderForTrace(parts);
            if (header is not null)
                Flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Sent,
                        ZLinkDispatchErrorSurface.RouteMeshChannel,
                        ZLinkDispatchMessageKind.Request,
                        header.MessageName,
                        channelName,
                        CorrelationId: header.CorrelationId
                    )
                );
        }
        return await nodeRuntime
            .EntryOutbound.RequestToChannelAsync(
                channelName,
                parts,
                timeout,
                cancellationToken,
                metadata,
                requestAdmission: requestAdmission
            )
            .ConfigureAwait(false);
    }

    internal static ZLinkEnvelopeHeader? TryReadEnvelopeHeaderForTrace(IReadOnlyList<Message> parts)
    {
        try
        {
            return ZLinkEnvelopeCodec.DecodeHeader(parts, validateFlow: false);
        }
        catch
        {
            // Malformed envelopes surface through the dispatch path, not tracing.
            return null;
        }
    }

    internal Message EncodeClientServerChannelCall<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        IZLinkRequestTerminalTrace? terminal = null
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeClientServerChannelCall(in write, message, terminal);
    }

    internal Message EncodeClientServerChannelCall<TMessage>(
        in ZLinkEnvelopeHeaderWrite header,
        TMessage message,
        IZLinkRequestTerminalTrace? terminal = null
    ) =>
        ZLinkOutboundEncoding.Encode(
            Flow,
            OutboundChannelMessage(ZLinkDispatchErrorSurface.Channel, in header, terminal),
            (header, message, Registration.Codecs),
            static state =>
                ZLinkClientCallCodec.EncodeClientServerRecordMessage(
                    in state.header,
                    state.message,
                    state.Codecs
                )
        );

    internal IReadOnlyList<Message> EncodeChannelCall<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        IZLinkRequestTerminalTrace? terminal = null
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeChannelCall(in write, message, terminal);
    }

    internal IReadOnlyList<Message> EncodeChannelCall<TMessage>(
        in ZLinkEnvelopeHeaderWrite header,
        TMessage message,
        IZLinkRequestTerminalTrace? terminal = null
    )
    {
        var clientServer = IsClientServerClientChannel(header.ChannelName);
        return ZLinkOutboundEncoding.Encode(
            Flow,
            OutboundChannelMessage(
                clientServer
                    ? ZLinkDispatchErrorSurface.Channel
                    : ZLinkDispatchErrorSurface.RouteMeshChannel,
                in header,
                terminal
            ),
            (header, message, Registration.Codecs, clientServer),
            static state =>
                state.clientServer
                    ? ZLinkClientCallCodec.EncodeClientServerRecord(
                        in state.header,
                        state.message,
                        state.Codecs
                    )
                    : ZLinkClientCallCodec.EncodeEnvelopeParts(
                        in state.header,
                        state.message,
                        state.Codecs
                    )
        );
    }

    private static ZLinkOutboundMessage OutboundChannelMessage(
        ZLinkDispatchErrorSurface surface,
        in ZLinkEnvelopeHeaderWrite header,
        IZLinkRequestTerminalTrace? terminal
    ) =>
        new(
            surface,
            header.Kind == ZLinkMessageKind.Request
                ? ZLinkDispatchMessageKind.Request
                : ZLinkDispatchMessageKind.Send,
            header.MessageName,
            header.ChannelName,
            CorrelationId: header.CorrelationId,
            Terminal: terminal
        );

    internal bool IsClientServerClientChannel(string channelName) =>
        FindClientServerChannel(channelName) is not null;

    private ZLinkChannelRegistration? FindClientServerChannel(string channelName) =>
        Registration.Channels.TryGetValue(channelName, out var channel)
        && channel.AutoConnectType == ZLinkLocationAutoConnectType.ClientServer
            ? channel
            : null;

    private bool UsesClientServerClientPath(string channelName)
    {
        var channel = FindClientServerChannel(channelName);
        if (channel is null)
            return false;
        if (channel.HasClientServerClient)
            return true;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotConfigured,
            $"ClientServer channel '{channelName}' has no local Client role."
        );
    }

    private ZLinkRouteMeshTargetClassification ClassifyAutomaticRouteMeshTarget(
        ZLinkSpotNodeRuntime nodeRuntime,
        string meshName,
        RoutingId targetNodeRid
    )
    {
        var livePeer = nodeRuntime.ClassifyLiveRouterTarget(targetNodeRid);
        if (livePeer != ZLinkRouteMeshTargetClassification.Unknown)
            return livePeer;

        var classification =
            _topologyQuery?.ClassifyRouteMeshTarget(meshName, targetNodeRid)
            ?? ZLinkRouteMeshTargetClassification.Unknown;

        // A location row can become visible before the local reconciler has
        // completed its first full descriptor snapshot. The target is then
        // known to the placement layer but not yet classifiable on this send
        // path. Keep that convergence window distinct from a RID that is
        // absent from a completed snapshot.
        if (
            classification == ZLinkRouteMeshTargetClassification.Unknown
            && _topologyQuery is not null
            && _topologyQuery.GetCompleteRouteMeshPeers(meshName) is null
        )
            classification = ZLinkRouteMeshTargetClassification.RequiredNotConnected;

        return classification;
    }

    internal const string PacketRouteTarget = "packet";
    internal const string SpotRouteTarget = "SPOT";

    internal void EnsureKnownRouteMeshPeer(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetKind,
        string targetName
    ) =>
        EnsureKnownRouteMeshPeer(
            GetMeshNodeRuntime(routerChannelId),
            routerChannelId,
            targetNodeRid,
            targetKind,
            targetName
        );

    private async ValueTask EnsureKnownRouteMeshPeerAsync(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetKind,
        string targetName
    ) =>
        EnsureKnownRouteMeshPeer(
            await GetMeshNodeRuntimeAsync(routerChannelId).ConfigureAwait(false),
            routerChannelId,
            targetNodeRid,
            targetKind,
            targetName
        );

    // The target is named only when a failure is reported, so the accepted
    // path builds no description string.
    internal void EnsureKnownRouteMeshPeer(
        ZLinkSpotNodeRuntime nodeRuntime,
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetKind,
        string targetName
    )
    {
        if (
            RequireKnownRouteMeshTarget(
                nodeRuntime,
                routerChannelId,
                targetNodeRid,
                targetKind,
                targetName
            ) == ZLinkRouteMeshTargetClassification.RequiredNotConnected
        )
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"Route channel '{routerChannelId}' is not connected to node '{targetNodeRid}' for {targetKind} '{targetName}'.",
                retryAdvice: ZLinkRetryAdvice.RetryAfterBackoff
            );
    }

    private ZLinkRouteMeshTargetClassification ClassifyRouteMeshTarget(
        ZLinkSpotNodeRuntime nodeRuntime,
        string meshName,
        RoutingId targetNodeRid
    ) =>
        nodeRuntime.Node.RoutingId == targetNodeRid
            ? nodeRuntime.Registration.ObjectRole == ZLinkMeshNodeObjectRole.Client
                ? ZLinkRouteMeshTargetClassification.ObjectClientTarget
                : ZLinkRouteMeshTargetClassification.ReadyEligible
            : nodeRuntime.UsesManualRouterAcquisition
                ? nodeRuntime.ClassifyManualRouterTarget(targetNodeRid)
                : ClassifyAutomaticRouteMeshTarget(nodeRuntime, meshName, targetNodeRid);

    internal ZLinkRouteMeshTargetClassification RequireKnownRouteMeshTarget(
        ZLinkSpotNodeRuntime nodeRuntime,
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetKind,
        string targetName
    )
    {
        var classification = ClassifyRouteMeshTarget(nodeRuntime, routerChannelId, targetNodeRid);
        return classification switch
        {
            ZLinkRouteMeshTargetClassification.ReadyEligible
            or ZLinkRouteMeshTargetClassification.RequiredNotConnected => classification,
            ZLinkRouteMeshTargetClassification.ObjectClientTarget
            or ZLinkRouteMeshTargetClassification.Unknown =>
                throw CreateUnknownRouteTargetException(
                    routerChannelId,
                    targetNodeRid,
                    targetKind,
                    targetName
                ),
            _ => throw new InvalidOperationException("Unknown RouteMesh target classification."),
        };
    }

    // Object Clients cannot receive Node direct requests. The MeshNode owns
    // request admission using its owner-lane route and descriptor observations.
    internal void RequireRouteMeshRequestTargetRole(
        ZLinkSpotNodeRuntime nodeRuntime,
        string meshName,
        RoutingId targetNodeRid,
        string packetName
    )
    {
        if (
            ClassifyRouteMeshTarget(nodeRuntime, meshName, targetNodeRid)
            == ZLinkRouteMeshTargetClassification.ObjectClientTarget
        )
            throw CreateUnknownRouteTargetException(
                meshName,
                targetNodeRid,
                PacketRouteTarget,
                packetName
            );
    }

    internal async ValueTask<ZLinkOneWaySubmitResult> SendToSpotViaRouterChannelAsync(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null
    )
    {
        using var operation = (
            await AdmitOperationAsync(boundExecution: true).ConfigureAwait(false)
        ).Enter();
        var handedOff = false;
        try
        {
            await EnsureKnownRouteMeshPeerAsync(
                    routerChannelId,
                    targetNodeRid,
                    SpotRouteTarget,
                    targetSpotId
                )
                .ConfigureAwait(false);

            var accepted = _spotRouteRouter.SendAsync(
                routerChannelId,
                targetNodeRid,
                targetSpotId,
                targetSpotGeneration,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration,
                parts,
                cancellationToken,
                metadata,
                readyRoute
            );
            handedOff = true;
            return await accepted.ConfigureAwait(false);
        }
        catch
        {
            if (!handedOff)
                ZLinkMessageParts.DisposeAll(parts);
            throw;
        }
    }

    internal RoutingId ResolveAcceptedSpotRouteNodeRid(string targetSpotNodeChannelName)
    {
        return _spotRouteRouter.ResolveAcceptedSpotRouteNodeRid(targetSpotNodeChannelName);
    }

    /// <summary>Performs the first non-blocking spot-send admission attempt
    /// after the route-mesh peer check.</summary>
    internal bool TrySendToSpotViaRouterChannelOnce(
        string routerChannelId,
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
        using var operation = EnterOperation(boundExecution: true);
        EnsureKnownRouteMeshPeer(routerChannelId, targetNodeRid, SpotRouteTarget, targetSpotId);
        return _spotRouteRouter.TrySendOnce(
            routerChannelId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            parts,
            metadata
        );
    }

    internal async ValueTask<ZLinkBackendRouteReceived> RequestToSpotViaRouterChannelAsync(
        string routerChannelId,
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
        Pb.InstanceRouteV1.Types.Case1? readyRoute = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        try
        {
            using var operation = (
                await AdmitOperationAsync(countAsRequest: true, boundExecution: true)
                    .ConfigureAwait(false)
            ).Enter();
            var metric = ZLinkRuntimeMetrics.StartRequest(routerChannelId, "spot");
            var outcome = ZLinkRuntimeMetrics.RequestCompleted;
            try
            {
                return await _spotRouteRouter
                    .RequestAsync(
                        routerChannelId,
                        targetNodeRid,
                        targetSpotId,
                        targetSpotGeneration,
                        targetNodeGeneration,
                        authorityOwnerGeneration,
                        ownerLeaseGeneration,
                        parts,
                        timeout,
                        cancellationToken,
                        metadata,
                        readyRoute,
                        requestAdmission: requestAdmission
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception error)
            {
                outcome = ZLinkRuntimeMetrics.RequestFailureOutcome(
                    error,
                    cancellationToken,
                    this.ShutdownToken
                );
                throw;
            }
            finally
            {
                metric.Complete(outcome);
            }
        }
        finally
        {
            ZLinkMessageParts.DisposeAll(parts);
        }
    }

    private static ZLinkFrameworkException CreateUnknownRouteTargetException(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetKind,
        string targetName,
        Exception? innerException = null
    )
    {
        return new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.NotFound,
            $"Route channel '{routerChannelId}' does not know node '{targetNodeRid}' for {targetKind} '{targetName}'.",
            innerException: innerException
        );
    }

    internal IAsyncDisposable GetMonitoringSocket(string sourceName)
    {
        return _channels.GetMonitoringSocket(GetOrStartState(), sourceName);
    }
}
