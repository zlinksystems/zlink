using Zlink.Framework.Runtime.Locations;
using Zlink.Framework.Runtime.Messaging;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotOutboundService : IZLinkSpotOutbound
{
    public IZLinkSpotSendCall SendToSpot<TMessage>(string spotId, TMessage message) =>
        ZLinkSpotAmbientContext.RequireCurrent().Outbound.SendToSpot(spotId, message);

    public IZLinkSpotRequestCall RequestToSpot<TMessage>(string spotId, TMessage request) =>
        ZLinkSpotAmbientContext.RequireCurrent().Outbound.RequestToSpot(spotId, request);

    public IZLinkPublishCall Publish<TEvent>(string channelName, string topic, TEvent message)
    {
        return ZLinkSpotAmbientContext
            .RequireCurrent()
            .Outbound.Publish(channelName, topic, message);
    }

    public IZLinkSendCall SendToChannel<TMessage>(string channelName, TMessage message)
    {
        return ZLinkSpotAmbientContext
            .RequireCurrent()
            .Outbound.SendToChannel(channelName, message);
    }

    public IZLinkRequestCall RequestToChannel<TMessage>(string channelName, TMessage request)
    {
        return ZLinkSpotAmbientContext
            .RequireCurrent()
            .Outbound.RequestToChannel(channelName, request);
    }
}

internal sealed class ZLinkInstanceSpotSendCall<TMessage>(
    ZLinkFrameworkRuntime runtime,
    InstanceSpotIntentAddress target,
    TMessage message
) : IZLinkSendCall, IZLinkSpotSendCall
{
    private ZLinkCallMetadata? _metadata;
    private ZLinkCallSubmissionGate _submission = new("Instance Spot send");
    private bool _instanceIntent = true;
    private bool _meshSelected;

    internal ZLinkInstanceSpotSendCall(
        ZLinkFrameworkRuntime runtime,
        string spotId,
        TMessage message
    )
        : this(runtime, new InstanceSpotIntentAddress(string.Empty, string.Empty, spotId), message)
    {
        _instanceIntent = false;
    }

    public IZLinkSpotSendCall InstanceSpot()
    {
        _instanceIntent = true;
        return this;
    }

    public IZLinkSpotSendCall InstanceSpot(string instanceSpotType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceSpotType);
        target = target with { InstanceSpotType = instanceSpotType };
        _instanceIntent = true;
        return this;
    }

    public IZLinkSpotSendCall InMesh(string meshName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        target = target with { MeshName = meshName };
        _meshSelected = true;
        return this;
    }

    IZLinkSpotSendCall IZLinkMetadataCall<IZLinkSpotSendCall>.Metadata(string key, string value)
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    IZLinkSpotSendCall IZLinkMetadataCall<IZLinkSpotSendCall>.Metadata(
        ZLinkMessageMetadata metadata
    )
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    public IZLinkSendCall Metadata(string key, string value)
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    public IZLinkSendCall Metadata(ZLinkMessageMetadata metadata)
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    public async ValueTask Async()
    {
        using var operation = (
            await runtime.AdmitOperationAsync(boundExecution: true).ConfigureAwait(false)
        ).Enter();
        _submission.Claim();
        var cancellationToken = runtime.OutboundStopToken;
        using var flowScope = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        if (_meshSelected && !_instanceIntent)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "InMesh is valid only for an Instance Spot intent."
            );
        ZLinkResolvedSpotHandle? handle;
        if (!_instanceIntent)
        {
            handle =
                await runtime
                    .ResolveSpotHandleAsync(target.SpotId, cancellationToken)
                    .ConfigureAwait(false)
                ?? throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    $"Spot '{target.SpotId}' was not found."
                );
        }
        else
        {
            var registration = runtime.Registration;
            var timeProvider = registration.TimeProvider;
            var submittedAt = timeProvider.GetUtcNow();
            var source = runtime.FindActorCreationSource(
                string.IsNullOrEmpty(target.MeshName) ? null : target.MeshName,
                out _
            );
            var sourceNodeName = source?.Registration.SpotNodeName ?? string.Empty;
            var activationTimeout = registration.ResolveMeshRequestTimeout(sourceNodeName);
            var activationDeadlineUnixMs = checked(
                (ulong)submittedAt.Add(activationTimeout).ToUnixTimeMilliseconds()
            );
            (target, handle) = await runtime
                .ResolveInstanceSpotAsync(target, cancellationToken, deadlineAt: null)
                .ConfigureAwait(false);
            if (handle is null)
            {
                var header = ZLinkClientCallCodec.CreateEnvelope(
                    timeProvider,
                    ZLinkMessageKind.Command,
                    target.MeshName,
                    ZLinkMessageNameResolver.ResolveFromMessage(message)
                );
                var metadata = ZLinkCallMetadata.Encode(_metadata);
                var parts = ZLinkClientCallCodec.EncodeOutboundParts(
                    runtime.Flow,
                    new ZLinkOutboundMessage(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        ZLinkDispatchMessageKind.Send,
                        header.MessageName,
                        MeshName: target.MeshName,
                        SpotId: target.SpotId,
                        InstanceSpotType: target.InstanceSpotType
                    ),
                    header,
                    message,
                    registration.Codecs
                );
                _ = await runtime
                    .ActivateInstanceSpotAsync(
                        target,
                        parts,
                        request: false,
                        activationTimeout,
                        metadata,
                        cancellationToken,
                        activationDeadlineUnixMs: activationDeadlineUnixMs
                    )
                    .ConfigureAwait(false);
                return;
            }
        }

        var call = new ZLinkRouteSpotSendCall<TMessage>(
            runtime,
            handle,
            message,
            _instanceIntent ? target.InstanceSpotType : null
        );
        call.Metadata(ZLinkCallMetadata.Snapshot(_metadata));
        await call.Async().ConfigureAwait(false);
    }
}

internal sealed class ZLinkInstanceSpotRequestCall<TRequest>(
    ZLinkFrameworkRuntime runtime,
    InstanceSpotIntentAddress target,
    TRequest request
) : ZLinkInstancePlacement, IZLinkRequestCall, IZLinkSpotRequestCall
{
    private ZLinkCallMetadata? _metadata;
    private string? _correlationId;
    private readonly ZLinkApplicationExecutionScope? _executionScope =
        ZLinkApplicationExecutionContext.Current;
    private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
    private TimeSpan? _timeout;
    private ZLinkCallSubmissionGate _submission = new("Instance Spot request");
    private bool _instanceIntent = true;
    private bool _exactSpotIdCall;
    private bool _meshSelected;

    internal ZLinkInstanceSpotRequestCall(
        ZLinkFrameworkRuntime runtime,
        string spotId,
        TRequest request
    )
        : this(runtime, new InstanceSpotIntentAddress(string.Empty, string.Empty, spotId), request)
    {
        _instanceIntent = false;
        _exactSpotIdCall = true;
    }

    public IZLinkSpotRequestCall InstanceSpot()
    {
        _instanceIntent = true;
        return this;
    }

    public IZLinkSpotRequestCall InstanceSpot(string instanceSpotType)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(instanceSpotType);
        target = target with { InstanceSpotType = instanceSpotType };
        _instanceIntent = true;
        return this;
    }

    public IZLinkSpotRequestCall InMesh(string meshName)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(meshName);
        target = target with { MeshName = meshName };
        _meshSelected = true;
        return this;
    }

    IZLinkSpotRequestCall IZLinkMetadataCall<IZLinkSpotRequestCall>.Metadata(
        string key,
        string value
    )
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    IZLinkSpotRequestCall IZLinkMetadataCall<IZLinkSpotRequestCall>.Metadata(
        ZLinkMessageMetadata metadata
    )
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    IZLinkSpotRequestCall IZLinkSpotRequestCall.Timeout(TimeSpan timeout)
    {
        Timeout(timeout);
        return this;
    }

    public IZLinkRequestCall Timeout(TimeSpan timeout)
    {
        ZLinkRequestTimeoutValidation.Validate(timeout, nameof(timeout));
        _timeout = timeout;
        return this;
    }

    public IZLinkRequestCall Metadata(string key, string value)
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    public IZLinkRequestCall Metadata(ZLinkMessageMetadata metadata)
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    public ZLinkRequest<TReply> Async<TReply>(CancellationToken cancellationToken = default) =>
        ZLinkRequestAdmission.Run(
            (Call: this, Token: cancellationToken),
            static (state, admission) =>
                state.Call.ExecuteAsync<TReply>(
                    ZLinkNestedRequestTerminator.Async,
                    state.Token,
                    admission
                )
        );

    public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default)
    {
        _submission.ThrowIfSubmitted();
        return ZLinkApplicationExecutionContext
            .RequireYieldTurn(_turn, "Instance Spot request")
            .YieldFrameworkCallAsync(
                token => ExecuteAsync<TReply>(ZLinkNestedRequestTerminator.Yield, token),
                cancellationToken
            );
    }

    private async ValueTask<TReply> ExecuteAsync<TReply>(
        ZLinkNestedRequestTerminator terminator,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        _submission.ThrowIfSubmitted();
        if (_exactSpotIdCall)
            ZLinkApplicationExecutionContext.ValidateSpotRequest(
                target.SpotId,
                terminator,
                _executionScope
            );
        using var operation = (
            await runtime.AdmitOperationAsync(boundExecution: true).ConfigureAwait(false)
        ).Enter();
        _submission.Claim();
        _correlationId = Systems.Zlink.Stream.Connector.Runtime.ZlinkStreamCorrelation.Next();
        if (_meshSelected && !_instanceIntent)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "InMesh is valid only for an Instance Spot intent."
            );
        var operationTimeout = _timeout ?? runtime.Registration.DefaultRequestTimeout;
        var deadline = runtime.Registration.TimeProvider.GetElapsedTime(0) + operationTimeout;

        while (true)
        {
            Remaining(deadline);
            var previousRefusal = LastRefusal;
            var handle = await ResolveHandleAsync(cancellationToken, deadline)
                .ConfigureAwait(false);
            try
            {
                if (handle is not null)
                    return await RequestExistingAsync<TReply>(
                            handle,
                            terminator,
                            Remaining(deadline),
                            cancellationToken,
                            requestAdmission: requestAdmission
                        )
                        .ConfigureAwait(false);

                if (!_instanceIntent)
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.NotFound,
                        $"Spot '{target.SpotId}' was not found."
                    );
                var activationTimeout = Remaining(deadline);
                var header = ZLinkClientCallCodec.CreateEnvelope(
                    runtime.Registration.TimeProvider,
                    ZLinkMessageKind.Request,
                    target.MeshName,
                    ZLinkMessageNameResolver.ResolveFromMessage(request),
                    activationTimeout,
                    correlationId: _correlationId
                );
                var metadata = ZLinkCallMetadata.Encode(_metadata);
                var parts = ZLinkClientCallCodec.EncodeOutboundParts(
                    runtime.Flow,
                    new ZLinkOutboundMessage(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        ZLinkDispatchMessageKind.Request,
                        header.MessageName,
                        MeshName: target.MeshName,
                        SpotId: target.SpotId,
                        InstanceSpotType: target.InstanceSpotType,
                        CorrelationId: header.CorrelationId
                    ),
                    header,
                    request,
                    runtime.Registration.Codecs
                );
                var reply = await runtime
                    .ActivateInstanceSpotAsync(
                        target,
                        parts,
                        request: true,
                        activationTimeout,
                        metadata,
                        cancellationToken,
                        requestAdmission: requestAdmission,
                        placement: this
                    )
                    .ConfigureAwait(false);
                return ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<TReply>(
                    reply,
                    "Instance Spot request reply is empty.",
                    "Instance Spot request failed.",
                    runtime.Registration.Codecs,
                    runtime.Flow.CaptureEnabled
                );
            }
            catch (ZLinkFrameworkException error)
                when (!ReferenceEquals(previousRefusal, LastRefusal)
                    && ReferenceEquals(error, LastRefusal)
                )
            {
                // A confirmed refusal excluded this run before we re-read authority.
            }
            catch (ZLinkFrameworkException error)
                when (_instanceIntent
                    && ZLinkSpotHandleRequestExecution.IsInstanceAuthorityRefusal(error)
                )
            {
                if (handle is null)
                    await Task.Delay(
                            ZLinkSpotRuntimeManager.LocationConvergencePollInterval,
                            runtime.Registration.TimeProvider,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
            }
        }
    }

    private async ValueTask<ZLinkResolvedSpotHandle?> ResolveHandleAsync(
        CancellationToken cancellationToken,
        TimeSpan deadlineAt
    )
    {
        if (!_instanceIntent)
            return await runtime
                .ResolveSpotHandleAsync(target.SpotId, cancellationToken)
                .ConfigureAwait(false);
        var resolution = await runtime
            .ResolveInstanceSpotAsync(target, cancellationToken, deadlineAt)
            .ConfigureAwait(false);
        target = resolution.Address;
        return resolution.Handle;
    }

    private async ValueTask<TReply> RequestExistingAsync<TReply>(
        ZLinkResolvedSpotHandle handle,
        ZLinkNestedRequestTerminator terminator,
        TimeSpan timeout,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        ZLinkApplicationExecutionContext.ValidateSpotRequest(
            handle.Snapshot.SpotId,
            terminator,
            _executionScope
        );
        var call = new ZLinkRouteSpotRequestCall<TRequest>(
            runtime,
            handle,
            request,
            _instanceIntent ? target.InstanceSpotType : null,
            _correlationId
        );
        call.Timeout(timeout);
        call.Metadata(ZLinkCallMetadata.Snapshot(_metadata));
        return await call.ExecuteAfterTerminatorAsync<TReply>(
                terminator,
                cancellationToken,
                requestAdmission: requestAdmission
            )
            .ConfigureAwait(false);
    }

    private TimeSpan Remaining(TimeSpan deadline)
    {
        var remaining = deadline - runtime.Registration.TimeProvider.GetElapsedTime(0);
        if (remaining <= TimeSpan.Zero)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Instance Spot request deadline elapsed.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        return remaining;
    }
}

internal sealed class ZLinkCurrentSpotSendCall<TMessage>(
    IZLinkCurrentSpotActivation activation,
    string channelName,
    TMessage message
) : IZLinkSendCall
{
    private ZLinkCallMetadata? _metadata;
    private ZLinkCallSubmissionGate _submission = new("Channel send");

    public IZLinkSendCall Metadata(string key, string value)
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    public IZLinkSendCall Metadata(ZLinkMessageMetadata metadata)
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    public async ValueTask Async()
    {
        var cancellationToken = CancellationToken.None;
        _submission.Claim();
        cancellationToken.ThrowIfCancellationRequested();
        var clientServer = activation.OutboundEndpoint.IsClientServerClientChannel(channelName);
        var metadata = ZLinkCallMetadata.EncodeChannel(_metadata, clientServer);
        var header = ZLinkClientCallCodec.CreateEnvelope(
            activation.TimeProvider,
            ZLinkMessageKind.Command,
            channelName,
            ZLinkMessageNameResolver.ResolveFromMessage(message),
            metadata: metadata.Header
        );
        if (clientServer)
        {
            var record = activation.OutboundEndpoint.EncodeClientServerChannelCall(header, message);
            var clientServerResult = await activation
                .OutboundEndpoint.SendClientServerChannelAsync(
                    channelName,
                    record,
                    cancellationToken
                )
                .ConfigureAwait(false);
            ZLinkOneWaySubmitOutcome.EnsureAccepted(clientServerResult, "Channel send");
            return;
        }
        var parts = activation.OutboundEndpoint.EncodeChannelCall(header, message);
        var result = await activation
            .OutboundEndpoint.SendToChannelAsync(
                channelName,
                parts,
                cancellationToken,
                metadata.Frame
            )
            .ConfigureAwait(false);
        ZLinkOneWaySubmitOutcome.EnsureAccepted(result, "Channel send");
    }
}

internal sealed class ZLinkCurrentSpotRequestCall<TMessage>(
    IZLinkCurrentSpotActivation activation,
    string channelName,
    TMessage request
) : IZLinkRequestCall
{
    private ZLinkCallMetadata? _metadata;
    private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
    private TimeSpan? _timeout;
    private ZLinkCallSubmissionGate _submission = new("Channel request");

    public IZLinkRequestCall Timeout(TimeSpan timeout)
    {
        ZLinkRequestTimeoutValidation.Validate(timeout, nameof(timeout));
        _timeout = timeout;
        return this;
    }

    public IZLinkRequestCall Metadata(string key, string value)
    {
        ZLinkCallMetadata.Set(ref _metadata, key, value);
        return this;
    }

    public IZLinkRequestCall Metadata(ZLinkMessageMetadata metadata)
    {
        ZLinkCallMetadata.Merge(ref _metadata, metadata);
        return this;
    }

    public ZLinkRequest<TReply> Async<TReply>(CancellationToken cancellationToken = default)
    {
        return ZLinkRequestAdmission.Run(
            (Call: this, Token: cancellationToken),
            static (state, admission) => state.Call.ExecuteAsync<TReply>(state.Token, admission)
        );
    }

    public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default)
    {
        _submission.ThrowIfSubmitted();
        return ZLinkApplicationExecutionContext
            .RequireYieldTurn(_turn, "Channel request")
            .YieldFrameworkCallAsync(token => ExecuteAsync<TReply>(token), cancellationToken);
    }

    private async ValueTask<TReply> ExecuteAsync<TReply>(
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        activation.OutboundEndpoint.ClaimRequestSubmission(ref _submission);
        var timeProvider = activation.TimeProvider;
        var startedTimestamp = timeProvider.GetTimestamp();
        var timeout = _timeout ?? activation.DefaultRequestTimeout;
        var packetName = ZLinkMessageNameResolver.ResolveFromMessage(request);
        //  Same spec 26 §2.2 terminal ownership as ZLinkChannelRequestCall: the
        //  spot-context channel request records its one `reply_received` here.
        var clientServer = activation.OutboundEndpoint.IsClientServerClientChannel(channelName);
        var terminal = activation.Flow.CaptureEnabled
            ? new ZLinkChannelRequestTerminalTrace(
                activation.Flow,
                clientServer
                    ? ZLinkDispatchErrorSurface.Channel
                    : ZLinkDispatchErrorSurface.RouteMeshChannel,
                packetName,
                channelName
            )
            : null;
        try
        {
            var metadata = ZLinkCallMetadata.EncodeChannel(_metadata, clientServer);
            var header = ZLinkClientCallCodec.CreateEnvelope(
                timeProvider,
                ZLinkMessageKind.Request,
                channelName,
                packetName,
                timeout,
                metadata: metadata.Header
            );
            terminal?.SetCorrelation(header.CorrelationId);
            var parts = activation.OutboundEndpoint.EncodeChannelCall(header, request, terminal);
            var submitTimeout = timeout;
            if (clientServer)
            {
                submitTimeout = timeout - timeProvider.GetElapsedTime(startedTimestamp);
                if (submitTimeout <= TimeSpan.Zero)
                {
                    ZLinkMessageParts.DisposeAll(parts);
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DeadlineExceeded,
                        $"ClientServer channel '{channelName}' request timed out.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );
                }
            }

            var reply = await activation.OutboundEndpoint.RequestToChannelAsync(
                channelName,
                parts,
                submitTimeout,
                cancellationToken,
                metadata.Frame,
                requestAdmission: requestAdmission
            );
            var decoded = ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<TReply>(
                reply,
                "SPOT channel request reply is empty.",
                "SPOT channel request failed.",
                activation.Codecs,
                activation.Flow.CaptureEnabled
            );
            terminal?.Succeeded();
            return decoded;
        }
        catch (Exception failure)
        {
            terminal?.Failed(failure);
            throw;
        }
        finally
        {
            terminal?.Dispose();
        }
    }
}
