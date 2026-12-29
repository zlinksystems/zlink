using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotOutboundEndpoint(
    IZLinkCurrentSpotActivation activation,
    ZLinkSpotOutboundTransport outbound,
    ZLinkFrameworkRuntime runtime
) : IZLinkSpotOutbound
{
    public IZLinkSpotSendCall SendToSpot<TMessage>(string spotId, TMessage message)
    {
        activation.EnsureOperationAllowed();
        return new ZLinkInstanceSpotSendCall<TMessage>(runtime, spotId, message);
    }

    public IZLinkSpotRequestCall RequestToSpot<TRequest>(string spotId, TRequest request)
    {
        activation.EnsureOperationAllowed();
        return new ZLinkInstanceSpotRequestCall<TRequest>(runtime, spotId, request);
    }

    public IZLinkPublishCall Publish<TEvent>(string channelName, string topic, TEvent message)
    {
        activation.EnsureOperationAllowed();
        return new ZLinkCurrentSpotPublishCall<TEvent>(activation, channelName, topic, message);
    }

    public IZLinkSendCall SendToChannel<TMessage>(string channelName, TMessage message)
    {
        activation.EnsureOperationAllowed();
        return new ZLinkCurrentSpotSendCall<TMessage>(activation, channelName, message);
    }

    public IZLinkRequestCall RequestToChannel<TRequest>(string channelName, TRequest request)
    {
        activation.EnsureOperationAllowed();
        return new ZLinkCurrentSpotRequestCall<TRequest>(activation, channelName, request);
    }

    /// <summary>Trace-only route-kind probe for the spot-context channel call
    /// builders (spec 26 §3.1 `channel_route_kind`).</summary>
    internal Message EncodeClientServerChannelCall<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message
    ) => runtime.EncodeClientServerChannelCall(header, message);

    internal IReadOnlyList<Message> EncodeChannelCall<TMessage>(
        ZLinkEnvelopeHeader header,
        TMessage message,
        IZLinkRequestTerminalTrace? terminal = null
    ) => runtime.EncodeChannelCall(header, message, terminal);

    internal bool IsClientServerClientChannel(string channelName) =>
        runtime.IsClientServerClientChannel(channelName);

    internal void ClaimRequestSubmission(ref ZLinkCallSubmissionGate submission) =>
        submission.ClaimRequest(runtime);

    public async ValueTask<ZLinkBackendRouteReceived> RequestToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        TimeSpan? timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        activation.EnsureOperationAllowed();
        using var operation = (
            await runtime.AdmitOperationAsync(countAsRequest: true).ConfigureAwait(false)
        ).Enter();
        var requestTimeout = timeout ?? activation.DefaultRequestTimeout;
        var metric = ZLinkRuntimeMetrics.StartRequest(activation.ChannelName, "channel");
        var outcome = ZLinkRuntimeMetrics.RequestCompleted;
        try
        {
            // A Spot may target a channel registered on any process-local
            // RouteMesh. Resolve that channel through the framework runtime;
            // the current Spot native socket only owns its own mesh.
            return await runtime
                .RequestToChannelAsync(
                    channelName,
                    parts,
                    requestTimeout,
                    cancellationToken,
                    metadata,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
        }
        catch (Exception error)
        {
            outcome = ZLinkRuntimeMetrics.RequestFailureOutcome(
                error,
                cancellationToken,
                runtime.ShutdownToken
            );
            throw;
        }
        finally
        {
            metric.Complete(outcome);
        }
    }

    public async ValueTask<ZLinkOneWaySubmitResult> SendClientServerChannelAsync(
        string channelName,
        Message record,
        CancellationToken cancellationToken
    )
    {
        var ownsRecord = true;
        try
        {
            activation.EnsureOperationAllowed();
            using var operation = (
                await runtime.AdmitOperationAsync().ConfigureAwait(false)
            ).Enter();
            ownsRecord = false;
            return await runtime
                .SendClientServerChannelAsync(
                    channelName,
                    record,
                    cancellationToken,
                    runtime.OutboundDrainingToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            if (ownsRecord)
                record.Dispose();
        }
    }

    public async ValueTask<ZLinkOneWaySubmitResult> SendToChannelAsync(
        string channelName,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        activation.EnsureOperationAllowed();
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        return await runtime
            .SendToChannelAsync(channelName, parts, cancellationToken, metadata)
            .ConfigureAwait(false);
    }

    public ValueTask<ZLinkBackendRouteReceived> RequestToSpotAsync(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        TimeSpan? timeout,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        activation.EnsureOperationAllowed();
        return runtime.RequestToSpotViaRouterChannelAsync(
            routerChannelId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            parts,
            timeout ?? activation.DefaultRequestTimeout,
            cancellationToken,
            metadata
        );
    }

    public async ValueTask<SubmitResult> PublishCurrentAsync(
        string channelName,
        string topic,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata,
        Action release,
        IZLinkRuntimeFailureReporter errorSink
    )
    {
        activation.EnsureOperationAllowed();
        using var operation = (await runtime.AdmitOperationAsync().ConfigureAwait(false)).Enter();
        var backgroundOperation = runtime.RetainOperationForBackgroundWork();
        var released = 0;

        void ReleaseWorkerResources()
        {
            if (Interlocked.Exchange(ref released, 1) != 0)
                return;
            release();
            backgroundOperation.Dispose();
        }

        try
        {
            return await ZLinkLogicalMulticastSubmitter
                .SubmitAsync(
                    runtime.LogicalMulticastWorkerPool,
                    () => outbound.PublishCurrent(channelName, topic, parts, metadata),
                    cancellationToken,
                    runtime.ShutdownToken,
                    ReleaseWorkerResources,
                    errorSink
                )
                .ConfigureAwait(false);
        }
        catch
        {
            ReleaseWorkerResources();
            throw;
        }
    }

    /// <summary>Performs one non-blocking spot-send admission attempt.
    /// False means that attempt was backpressured.</summary>
    public bool TrySendToSpotOnce(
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
        activation.EnsureOperationAllowed();
        return runtime.TrySendToSpotViaRouterChannelOnce(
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

    public ValueTask<ZLinkOneWaySubmitResult> SendToSpotAsync(
        string routerChannelId,
        RoutingId targetNodeRid,
        string targetSpotId,
        ulong targetSpotGeneration,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        Pb.MetadataFrame? metadata = default
    )
    {
        activation.EnsureOperationAllowed();
        return runtime.SendToSpotViaRouterChannelAsync(
            routerChannelId,
            targetNodeRid,
            targetSpotId,
            targetSpotGeneration,
            targetNodeGeneration,
            authorityOwnerGeneration,
            ownerLeaseGeneration,
            parts,
            cancellationToken,
            metadata
        );
    }
}
