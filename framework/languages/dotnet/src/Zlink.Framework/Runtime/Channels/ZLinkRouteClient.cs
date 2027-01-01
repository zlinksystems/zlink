using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Channels;

using System.Diagnostics;
using Zlink.Framework.Runtime.Messaging;

//  Owns the single spec 26 §2.2 `reply_received` terminal for one outbound
//  channel/node request. Mirrors Java `beginRequestTerminal` and Node
//  `traceTerminal`: the interlocked flag keeps the emission exactly-once across
//  reselection retries, decode failures, error replies, and wrapper layers.
internal sealed class ZLinkChannelRequestTerminalTrace(
    ZLinkMessageFlowTracer tracer,
    ZLinkDispatchErrorSurface surface,
    string packetName,
    string? channelName = null,
    string? meshName = null,
    string? targetRid = null
) : IZLinkRequestTerminalTrace, IDisposable
{
    private readonly long _started = Stopwatch.GetTimestamp();
    private string? _correlationId;
    private ZLinkMessageFlowResult _result = ZLinkMessageFlowResult.Failed;
    private int _emitted;

    public void SetCorrelation(string? correlationId) => _correlationId = correlationId;

    public void Succeeded() => _result = ZLinkMessageFlowResult.Succeeded;

    public void EncodeFailed() => _emitted = 1;

    public void Failed(Exception failure)
    {
        _result = failure switch
        {
            OperationCanceledException => ZLinkMessageFlowResult.Cancelled,
            ZLinkFrameworkException { Kind: ZLinkFrameworkErrorKind.ShuttingDown } =>
                ZLinkMessageFlowResult.Shutdown,
            _ => ZLinkMessageFlowResult.Failed,
        };
    }

    public void Dispose()
    {
        if (Interlocked.Exchange(ref _emitted, 1) != 0)
            return;
        if (!tracer.Enabled(ZLinkMessageFlowOutcome.ReplyReceived, _result))
            return;
        tracer.Trace(
            new ZLinkMessageFlowEvent(
                ZLinkMessageFlowOutcome.ReplyReceived,
                surface,
                ZLinkDispatchMessageKind.Request,
                packetName,
                channelName,
                CorrelationId: _correlationId,
                MeshName: meshName,
                TargetRid: targetRid,
                DurationSeconds: tracer.DetailedEnabled
                    ? Stopwatch.GetElapsedTime(_started).TotalSeconds
                    : null,
                Result: _result
            )
        );
    }
}

internal sealed class ZLinkRouteClient(ZLinkFrameworkRuntime runtime) : IZLinkRouteClient
{
    private readonly ZLinkEnvelopeCodec.PreparedEncoding _commandPrefix = new();
    private readonly ZLinkEnvelopeCodec.PreparedEncoding _requestPrefix = new();

    public IZLinkSendCall SendToNode<TMessage>(
        string meshName,
        RoutingId targetNodeRid,
        TMessage message
    )
    {
        return new ZLinkRouteSendCall<TMessage>(
            runtime,
            meshName,
            targetNodeRid,
            message,
            _commandPrefix
        );
    }

    public IZLinkRequestCall RequestToNode<TRequest>(
        string meshName,
        RoutingId targetNodeRid,
        TRequest request
    )
    {
        return new ZLinkRouteRequestCall<TRequest>(
            runtime,
            meshName,
            targetNodeRid,
            request,
            _requestPrefix
        );
    }

    public IZLinkSendCall SendToChannel<TMessage>(string channelName, TMessage message)
    {
        return new ZLinkChannelSendCall<TMessage>(runtime, channelName, message, _commandPrefix);
    }

    public IZLinkRequestCall RequestToChannel<TRequest>(string channelName, TRequest request)
    {
        return new ZLinkChannelRequestCall<TRequest>(runtime, channelName, request, _requestPrefix);
    }
}

internal sealed class ZLinkSpotClient(ZLinkFrameworkRuntime runtime) : IZLinkSpotClient
{
    public IZLinkSpotSendCall SendToSpot<TMessage>(string spotId, TMessage message) =>
        new ZLinkInstanceSpotSendCall<TMessage>(runtime, spotId, message);

    public IZLinkSpotRequestCall RequestToSpot<TRequest>(string spotId, TRequest request) =>
        new ZLinkInstanceSpotRequestCall<TRequest>(runtime, spotId, request);
}

internal sealed class ZLinkChannelSendCall<TMessage>(
    ZLinkFrameworkRuntime runtime,
    string channelName,
    TMessage message,
    ZLinkEnvelopeCodec.PreparedEncoding prefix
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
        var cancellationToken = runtime.GetSendCancellationToken();
        runtime.EnsureChannelOperationAdmitted();
        _submission.Claim();
        if (runtime.IsClientServerClientChannel(channelName))
        {
            var record = EncodeClientServerRecord();
            var csResult = await runtime
                .SendClientServerChannelAsync(
                    channelName,
                    record,
                    cancellationToken,
                    runtime.OutboundDrainingToken
                )
                .ConfigureAwait(false);
            ZLinkOneWaySubmitOutcome.EnsureAccepted(csResult, "Channel send");
            return;
        }

        var parts = EncodePayloadParts(out var metadata);
        var result = await runtime
            .SendToChannelAsync(channelName, parts, cancellationToken, metadata)
            .ConfigureAwait(false);
        ZLinkOneWaySubmitOutcome.EnsureAccepted(result, "Channel send");
    }

    private Message EncodeClientServerRecord()
    {
        var selected = ZLinkCallMetadata.EncodeChannel(_metadata, clientServer: true);
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Command,
            channelName,
            ZLinkMessageNameResolver.ResolveFromMessage(message),
            metadata: selected.Header,
            encoding: prefix
        );
        return runtime.EncodeClientServerChannelCall(header, message);
    }

    private IReadOnlyList<Message> EncodePayloadParts(out Pb.MetadataFrame? metadata)
    {
        var clientServer = runtime.IsClientServerClientChannel(channelName);
        var selected = ZLinkCallMetadata.EncodeChannel(_metadata, clientServer);
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Command,
            channelName,
            ZLinkMessageNameResolver.ResolveFromMessage(message),
            metadata: selected.Header,
            encoding: prefix
        );
        metadata = selected.Frame;
        return runtime.EncodeChannelCall(header, message);
    }
}

internal sealed class ZLinkChannelRequestCall<TRequest>(
    ZLinkFrameworkRuntime runtime,
    string channelName,
    TRequest request,
    ZLinkEnvelopeCodec.PreparedEncoding prefix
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
        if (runtime.IsClientServerClientChannel(channelName))
            return ExecuteClientServerAsync<TReply>(cancellationToken);
        return ZLinkRequestAdmission.Run(
            (Call: this, Token: cancellationToken),
            static (state, admission) => state.Call.ExecuteAsync<TReply>(state.Token, admission)
        );
    }

    private ZLinkRequest<TReply> ExecuteClientServerAsync<TReply>(
        CancellationToken cancellationToken
    )
    {
        ZLinkChannelRequestTerminalTrace? terminal = null;
        try
        {
            _submission.ClaimRequest(runtime);
            runtime.EnsureChannelOperationAdmitted();
            var timeProvider = runtime.Registration.TimeProvider;
            var startedTimestamp = timeProvider.GetTimestamp();
            var packetName = ZLinkMessageNameResolver.ResolveFromMessage(request);
            var timeout =
                _timeout ?? runtime.Registration.ResolveChannelRequestTimeout(channelName);
            terminal = runtime.Flow.CaptureEnabled
                ? new ZLinkChannelRequestTerminalTrace(
                    runtime.Flow,
                    ZLinkDispatchErrorSurface.Channel,
                    packetName,
                    channelName
                )
                : null;
            var (headerMetadata, _) = ZLinkCallMetadata.EncodeChannel(
                _metadata,
                clientServer: true
            );
            var header = ZLinkClientCallCodec.CreateEnvelope(
                timeProvider,
                ZLinkMessageKind.Request,
                channelName,
                packetName,
                timeout,
                metadata: headerMetadata,
                encoding: prefix
            );
            terminal?.SetCorrelation(header.CorrelationId);
            var record = runtime.EncodeClientServerChannelCall(header, request, terminal);
            var remaining = timeout - timeProvider.GetElapsedTime(startedTimestamp);
            if (remaining <= TimeSpan.Zero)
            {
                record.Dispose();
                throw new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.DeadlineExceeded,
                    $"ClientServer channel '{channelName}' request timed out.",
                    ZLinkRetryAdvice.RetryAfterBackoff
                );
            }
            ZLinkClientServerClientRuntime clientRuntime;
            try
            {
                clientRuntime = runtime.ResolveClientServerClientRuntime(channelName);
            }
            catch
            {
                record.Dispose();
                throw;
            }
            var submission = clientRuntime.TrySubmitRequestRecord(
                record,
                remaining,
                cancellationToken
            );
            if (submission.Kind == ZLinkClientServerClientRuntime.RequestSubmitKind.Immediate)
            {
                return new ZLinkRequest<TReply>(
                    ValueTask.CompletedTask,
                    AwaitImmediateClientServerReplyAsync<TReply>(
                        clientRuntime,
                        submission.ReplyTask!,
                        submission.SubmissionCancellation!,
                        cancellationToken,
                        packetName,
                        terminal
                    )
                );
            }
            if (submission.Kind == ZLinkClientServerClientRuntime.RequestSubmitKind.Backpressured)
            {
                return ZLinkRequestAdmission.Run(
                    (
                        Call: this,
                        ClientRuntime: clientRuntime,
                        Admitted: submission.Admitted!,
                        ReplyTask: submission.ReplyTask!,
                        Remaining: remaining,
                        Token: cancellationToken,
                        SubmissionCancellation: submission.SubmissionCancellation!,
                        PacketName: packetName,
                        Terminal: terminal
                    ),
                    static (state, admission) =>
                        state.Call.AwaitBackpressuredClientServerReplyAsync<TReply>(
                            state.ClientRuntime,
                            state.Admitted,
                            state.ReplyTask,
                            state.Remaining,
                            state.Token,
                            admission,
                            state.SubmissionCancellation,
                            state.PacketName,
                            state.Terminal
                        )
                );
            }
            if (submission.Kind == ZLinkClientServerClientRuntime.RequestSubmitKind.Canceled)
                throw new OperationCanceledException(submission.CanceledToken);
            throw submission.Error!;
        }
        catch (Exception failure)
        {
            terminal?.Failed(failure);
            terminal?.Dispose();
            return CreateFailedRequest<TReply>(failure);
        }
    }

    private async ValueTask<TReply> AwaitImmediateClientServerReplyAsync<TReply>(
        ZLinkClientServerClientRuntime clientRuntime,
        Task<IReadOnlyList<Message>> replyTask,
        ZLinkClientServerClientRuntime.SubmissionCancellation submissionCancellation,
        CancellationToken cancellationToken,
        string packetName,
        ZLinkChannelRequestTerminalTrace? terminal
    )
    {
        try
        {
            IReadOnlyList<Message> replyParts;
            try
            {
                replyParts = await replyTask.ConfigureAwait(false);
            }
            catch (Exception error)
            {
                var mapped = clientRuntime.MapImmediateReplyException(error, cancellationToken);
                if (ReferenceEquals(mapped, error))
                    throw;
                throw mapped;
            }
            finally
            {
                clientRuntime.CompleteImmediateRequest(replyTask, submissionCancellation);
            }
            var decoded = DecodeClientServerReply<TReply>(replyParts, packetName);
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

    private async ValueTask<TReply> AwaitBackpressuredClientServerReplyAsync<TReply>(
        ZLinkClientServerClientRuntime clientRuntime,
        Task admitted,
        Task<IReadOnlyList<Message>> replyTask,
        TimeSpan remaining,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission requestAdmission,
        ZLinkClientServerClientRuntime.SubmissionCancellation submissionCancellation,
        string packetName,
        ZLinkChannelRequestTerminalTrace? terminal
    )
    {
        try
        {
            var replyParts = await clientRuntime
                .AwaitBackpressuredReplyAsync(
                    admitted,
                    replyTask,
                    remaining,
                    cancellationToken,
                    requestAdmission,
                    runtime.OutboundDrainingToken,
                    submissionCancellation
                )
                .ConfigureAwait(false);
            var decoded = DecodeClientServerReply<TReply>(replyParts, packetName);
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

    private TReply DecodeClientServerReply<TReply>(
        IReadOnlyList<Message> replyParts,
        string packetName
    ) =>
        ZLinkClientCallCodec.DecodeChannelRecordReplyAndDispose<TReply>(
            replyParts,
            "Channel request reply is empty.",
            "Channel request failed for '{0}'.",
            runtime.Registration.Codecs,
            runtime.Flow.CaptureEnabled,
            packetName
        );

    private static ZLinkRequest<TReply> CreateFailedRequest<TReply>(Exception failure)
    {
        if (failure is OperationCanceledException canceled)
        {
            var failedAdmitted = Task.FromException(failure);
            _ = failedAdmitted.Exception;
            var token = canceled.CancellationToken.IsCancellationRequested
                ? canceled.CancellationToken
                : new CancellationToken(true);
            return new ZLinkRequest<TReply>(
                new ValueTask(failedAdmitted),
                ValueTask.FromCanceled<TReply>(token)
            );
        }
        var failed = Task.FromException<TReply>(failure);
        _ = failed.Exception;
        return new ZLinkRequest<TReply>(new ValueTask(failed), new ValueTask<TReply>(failed));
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
        _submission.ClaimRequest(runtime);
        runtime.EnsureChannelOperationAdmitted();
        var timeProvider = runtime.Registration.TimeProvider;
        var startedTimestamp = timeProvider.GetTimestamp();
        var packetName = ZLinkMessageNameResolver.ResolveFromMessage(request);
        var timeout = _timeout ?? runtime.Registration.ResolveChannelRequestTimeout(channelName);
        var clientServer = runtime.IsClientServerClientChannel(channelName);
        var terminal = runtime.Flow.CaptureEnabled
            ? new ZLinkChannelRequestTerminalTrace(
                runtime.Flow,
                clientServer
                    ? ZLinkDispatchErrorSurface.Channel
                    : ZLinkDispatchErrorSurface.RouteMeshChannel,
                packetName,
                channelName
            )
            : null;
        try
        {
            var (headerMetadata, metadata) = ZLinkCallMetadata.EncodeChannel(
                _metadata,
                clientServer
            );
            var header = ZLinkClientCallCodec.CreateEnvelope(
                timeProvider,
                ZLinkMessageKind.Request,
                channelName,
                packetName,
                timeout,
                metadata: headerMetadata,
                encoding: prefix
            );
            terminal?.SetCorrelation(header.CorrelationId);
            TReply decoded;
            if (clientServer)
            {
                var record = runtime.EncodeClientServerChannelCall(header, request, terminal);
                var remaining = timeout - timeProvider.GetElapsedTime(startedTimestamp);
                if (remaining <= TimeSpan.Zero)
                {
                    record.Dispose();
                    throw new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.DeadlineExceeded,
                        $"ClientServer channel '{channelName}' request timed out.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    );
                }
                var replyParts = await runtime
                    .RequestClientServerChannelAsync(
                        channelName,
                        record,
                        remaining,
                        cancellationToken,
                        runtime.OutboundDrainingToken,
                        requestAdmission: requestAdmission
                    )
                    .ConfigureAwait(false);
                decoded = DecodeClientServerReply<TReply>(replyParts, packetName);
            }
            else
            {
                var parts = runtime.EncodeChannelCall(header, request, terminal);
                requestAdmission?.CountIn(runtime.SentMeshRequests);
                ZLinkBackendRouteReceived reply;
                try
                {
                    reply = await runtime
                        .RequestToChannelAsync(
                            channelName,
                            parts,
                            timeout,
                            cancellationToken,
                            metadata,
                            requestAdmission: requestAdmission
                        )
                        .ConfigureAwait(false);
                }
                catch (Exception failure)
                {
                    requestAdmission?.End(runtime.SentMeshRequests, failure);
                    throw;
                }
                requestAdmission?.End(runtime.SentMeshRequests, null);
                decoded = ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<TReply>(
                    reply,
                    "Channel request reply is empty.",
                    "Channel request failed for '{0}'.",
                    runtime.Registration.Codecs,
                    runtime.Flow.CaptureEnabled,
                    packetName
                );
            }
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

internal sealed class ZLinkRouteSendCall<TMessage>(
    ZLinkFrameworkRuntime runtime,
    string meshName,
    RoutingId targetNodeRid,
    TMessage message,
    ZLinkEnvelopeCodec.PreparedEncoding? prefix = null
) : IZLinkSendCall
{
    private ZLinkCallMetadata? _metadata;
    private readonly string _messageName = ZLinkMessageNameResolver.ResolveFromMessage(message);
    private ZLinkCallSubmissionGate _submission = new("MeshNode send");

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
        var cancellationToken = runtime.GetSendCancellationToken();
        runtime.EnsureChannelOperationAdmitted();
        _submission.Claim();
        var nodeRuntime = runtime.GetMeshNodeRuntime(meshName);
        var metadata = ZLinkCallMetadata.Encode(_metadata);
        var parts = EncodePayloadParts();
        var handedOff = false;
        try
        {
            runtime.EnsureKnownRouteMeshPeer(
                nodeRuntime,
                meshName,
                targetNodeRid,
                ZLinkFrameworkRuntime.PacketRouteTarget,
                _messageName
            );
            handedOff = true;
            var result = await nodeRuntime
                .SendToNodeAsync(targetNodeRid, parts, cancellationToken, metadata)
                .ConfigureAwait(false);
            ZLinkOneWaySubmitOutcome.EnsureAccepted(result, "Node send");
            if (runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Sent))
                runtime.Flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Sent,
                        ZLinkDispatchErrorSurface.RouteMeshChannel,
                        ZLinkDispatchMessageKind.Send,
                        _messageName,
                        MeshName: meshName,
                        TargetRid: targetNodeRid.ToString()
                    )
                );
        }
        catch
        {
            if (!handedOff)
                DisposeBeforeHandoff(parts);
            throw;
        }
    }

    internal static void DisposeBeforeHandoff(IReadOnlyList<Message> parts) =>
        ZLinkMessageParts.DisposeAll(parts);

    private IReadOnlyList<Message> EncodePayloadParts()
    {
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Command,
            meshName,
            _messageName,
            encoding: prefix
        );
        return ZLinkClientCallCodec.EncodeOutboundParts(
            runtime.Flow,
            new ZLinkOutboundMessage(
                ZLinkDispatchErrorSurface.Node,
                ZLinkDispatchMessageKind.Send,
                _messageName,
                MeshName: meshName,
                TargetRid: targetNodeRid
            ),
            header,
            message,
            runtime.Registration.Codecs
        );
    }
}

internal sealed class ZLinkRouteRequestCall<TRequest>(
    ZLinkFrameworkRuntime runtime,
    string meshName,
    RoutingId targetNodeRid,
    TRequest request,
    ZLinkEnvelopeCodec.PreparedEncoding prefix
) : IZLinkRequestCall
{
    private ZLinkCallMetadata? _metadata;
    private TimeSpan? _timeout;
    private ZLinkCallSubmissionGate _submission = new("MeshNode request");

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
        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.InvalidOperation,
            "MeshNode request does not support Yield."
        );
    }

    private ValueTask<TReply> ExecuteAsync<TReply>(
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        _submission.ClaimRequest(runtime);
        runtime.EnsureChannelOperationAdmitted();
        var nodeRuntime = runtime.GetMeshNodeRuntime(meshName);
        var timeout =
            _timeout
            ?? nodeRuntime.Registration.DefaultRequestTimeout
            ?? runtime.Registration.DefaultRequestTimeout;
        var packetName = ZLinkMessageNameResolver.ResolveFromMessage(request);
        var terminal = runtime.Flow.CaptureEnabled
            ? new ZLinkChannelRequestTerminalTrace(
                runtime.Flow,
                ZLinkDispatchErrorSurface.RouteMeshChannel,
                packetName,
                meshName: meshName,
                targetRid: targetNodeRid.ToString()
            )
            : null;
        try
        {
            runtime.RequireRouteMeshRequestTargetRole(
                nodeRuntime,
                meshName,
                targetNodeRid,
                packetName
            );
            var header = ZLinkClientCallCodec.CreateEnvelope(
                runtime.Registration.TimeProvider,
                ZLinkMessageKind.Request,
                meshName,
                packetName,
                timeout,
                encoding: prefix
            );
            terminal?.SetCorrelation(header.CorrelationId);
            var metadata = ZLinkCallMetadata.Encode(_metadata);
            var parts = ZLinkClientCallCodec.EncodeOutboundParts(
                runtime.Flow,
                new ZLinkOutboundMessage(
                    ZLinkDispatchErrorSurface.Node,
                    ZLinkDispatchMessageKind.Request,
                    packetName,
                    MeshName: meshName,
                    TargetRid: targetNodeRid,
                    CorrelationId: header.CorrelationId,
                    Terminal: terminal
                ),
                header,
                request,
                runtime.Registration.Codecs
            );
            if (runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Sent))
                runtime.Flow.Trace(
                    new ZLinkMessageFlowEvent(
                        ZLinkMessageFlowOutcome.Sent,
                        ZLinkDispatchErrorSurface.RouteMeshChannel,
                        ZLinkDispatchMessageKind.Request,
                        packetName,
                        CorrelationId: header.CorrelationId,
                        MeshName: meshName,
                        TargetRid: targetNodeRid.ToString()
                    )
                );
            requestAdmission?.CountIn(runtime.SentMeshRequests);
            return nodeRuntime.RequestToNodeDirectAsync(
                targetNodeRid,
                parts,
                timeout,
                cancellationToken,
                reply =>
                    ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<TReply>(
                        reply,
                        "Node request reply is empty.",
                        "Node request failed for '{0}'.",
                        runtime.Registration.Codecs,
                        runtime.Flow.CaptureEnabled,
                        packetName
                    ),
                Complete,
                metadata,
                requestAdmission: requestAdmission
            );
        }
        catch (Exception failure)
        {
            Complete(failure);
            var completion =
                System.Runtime.CompilerServices.AsyncValueTaskMethodBuilder<TReply>.Create();
            completion.SetException(failure);
            return completion.Task;
        }

        Exception? Complete(Exception? failure)
        {
            requestAdmission?.End(runtime.SentMeshRequests, failure);
            try
            {
                if (failure is null)
                    terminal?.Succeeded();
                else
                    terminal?.Failed(failure);
                return failure;
            }
            finally
            {
                terminal?.Dispose();
            }
        }
    }
}

// A null instanceSpotType is no Instance Spot intent; an empty one is an intent without a type.
internal sealed class ZLinkRouteSpotSendCall<TMessage>(
    ZLinkFrameworkRuntime runtime,
    ZLinkResolvedSpotHandle target,
    TMessage message,
    string? instanceSpotType = null
) : IZLinkSendCall
{
    private ZLinkCallMetadata? _metadata;
    private ZLinkCallSubmissionGate _submission = new("Spot send");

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
        var cancellationToken = runtime.GetSendCancellationToken();
        _submission.Claim();
        var snapshot = target.Snapshot;
        var header = ZLinkClientCallCodec.CreateEnvelope(
            runtime.Registration.TimeProvider,
            ZLinkMessageKind.Command,
            snapshot.RouterChannelId,
            ZLinkMessageNameResolver.ResolveFromMessage(message)
        );
        var parts = ZLinkClientCallCodec.EncodeOutboundParts(
            runtime.Flow,
            new ZLinkOutboundMessage(
                instanceSpotType is not null
                    ? ZLinkDispatchErrorSurface.InstanceSpot
                    : ZLinkDispatchErrorSurface.SpotRoute,
                ZLinkDispatchMessageKind.Send,
                header.MessageName,
                MeshName: snapshot.RouterChannelId,
                SpotId: snapshot.SpotId,
                InstanceSpotType: instanceSpotType,
                TargetRid: snapshot.NodeRid
            ),
            header,
            message,
            runtime.Registration.Codecs
        );
        try
        {
            var result = await runtime
                .SendToSpotViaRouterChannelAsync(
                    snapshot.RouterChannelId,
                    snapshot.NodeRid,
                    snapshot.SpotId,
                    (ulong)snapshot.Generation,
                    snapshot.NodeGeneration,
                    snapshot.AuthorityOwnerGeneration,
                    snapshot.OwnerLeaseGeneration,
                    parts,
                    cancellationToken,
                    ZLinkCallMetadata.Encode(_metadata),
                    ZLinkServiceWireCodec.CreateInstanceReadyRoute(
                        snapshot,
                        instanceSpotType is not null
                    )
                )
                .ConfigureAwait(false);
            ZLinkOneWaySubmitOutcome.EnsureAccepted(
                result,
                "Spot send",
                ZLinkFrameworkErrorKind.NotFound
            );
        }
        catch (Exception error)
        {
            if (instanceSpotType is not null)
                runtime.ReportInstanceSpotFailure(
                    snapshot.RouterChannelId,
                    snapshot.NodeRid,
                    snapshot.SpotId,
                    null,
                    false,
                    header.MessageName,
                    error
                );
            if (
                error is ZLinkFrameworkException frameworkError
                && ZLinkSpotHandleRequestExecution.IsStaleRoute(frameworkError)
            )
                await target.InvalidateRouteAsync().ConfigureAwait(false);
            throw;
        }
    }
}

// A null instanceSpotType is no Instance Spot intent; an empty one is an intent without a type.
internal sealed class ZLinkRouteSpotRequestCall<TRequest>(
    ZLinkFrameworkRuntime runtime,
    ZLinkResolvedSpotHandle target,
    TRequest request,
    string? instanceSpotType = null,
    string? correlationId = null
) : IZLinkRequestCall
{
    private ZLinkCallMetadata? _metadata;
    private readonly ZLinkApplicationExecutionScope? _executionScope =
        ZLinkApplicationExecutionContext.Current;
    private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
    private TimeSpan? _timeout;
    private ZLinkCallSubmissionGate _submission = new("Spot request");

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
            static (state, admission) =>
            {
                state.Call.ValidateTerminator(ZLinkNestedRequestTerminator.Async);
                return state.Call.SubmitAsync<TReply>(state.Token, admission);
            }
        );
    }

    public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default)
    {
        _submission.ThrowIfSubmitted();
        ValidateTerminator(ZLinkNestedRequestTerminator.Yield);
        return ZLinkApplicationExecutionContext
            .RequireYieldTurn(_turn, "Spot request")
            .YieldFrameworkCallAsync(token => SubmitAsync<TReply>(token), cancellationToken);
    }

    internal ValueTask<TReply> ExecuteAfterTerminatorAsync<TReply>(
        ZLinkNestedRequestTerminator terminator,
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        ValidateTerminator(terminator);
        return ExecuteAsync<TReply>(cancellationToken, requestAdmission);
    }

    private void ValidateTerminator(ZLinkNestedRequestTerminator terminator) =>
        ZLinkApplicationExecutionContext.ValidateSpotRequest(
            target.Snapshot.SpotId,
            terminator,
            _executionScope
        );

    private ValueTask<TReply> SubmitAsync<TReply>(
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        _submission.ClaimRequest(runtime);
        return ExecuteAsync<TReply>(cancellationToken, requestAdmission);
    }

    private ValueTask<TReply> ExecuteAsync<TReply>(
        CancellationToken cancellationToken,
        ZLinkRequestAdmission? requestAdmission = null
    ) =>
        ZLinkSpotHandleRequestExecution.ExecuteAsync(
            target,
            async snapshot =>
            {
                var packetName = ZLinkMessageNameResolver.ResolveFromMessage(request);
                var timeout =
                    _timeout
                    ?? runtime.Registration.ResolveMeshRequestTimeout(snapshot.RouterChannelId);
                var header = ZLinkClientCallCodec.CreateEnvelope(
                    runtime.Registration.TimeProvider,
                    ZLinkMessageKind.Request,
                    snapshot.RouterChannelId,
                    packetName,
                    timeout,
                    correlationId: correlationId
                );
                var parts = ZLinkClientCallCodec.EncodeOutboundParts(
                    runtime.Flow,
                    new ZLinkOutboundMessage(
                        instanceSpotType is not null
                            ? ZLinkDispatchErrorSurface.InstanceSpot
                            : ZLinkDispatchErrorSurface.SpotRoute,
                        ZLinkDispatchMessageKind.Request,
                        packetName,
                        MeshName: snapshot.RouterChannelId,
                        SpotId: snapshot.SpotId,
                        InstanceSpotType: instanceSpotType,
                        TargetRid: snapshot.NodeRid,
                        CorrelationId: header.CorrelationId
                    ),
                    header,
                    request,
                    runtime.Registration.Codecs
                );
                try
                {
                    var reply = await runtime
                        .RequestToSpotViaRouterChannelAsync(
                            snapshot.RouterChannelId,
                            snapshot.NodeRid,
                            snapshot.SpotId,
                            (ulong)snapshot.Generation,
                            snapshot.NodeGeneration,
                            snapshot.AuthorityOwnerGeneration,
                            snapshot.OwnerLeaseGeneration,
                            parts,
                            timeout,
                            cancellationToken,
                            ZLinkCallMetadata.Encode(_metadata),
                            ZLinkServiceWireCodec.CreateInstanceReadyRoute(
                                snapshot,
                                instanceSpotType is not null
                            ),
                            requestAdmission: requestAdmission
                        )
                        .ConfigureAwait(false);
                    return ZLinkClientCallCodec.DecodeEnvelopeReplyAndDispose<TReply>(
                        reply,
                        "SPOT route request reply is empty.",
                        "SPOT route request failed for '{0}'.",
                        runtime.Registration.Codecs,
                        runtime.Flow.CaptureEnabled,
                        packetName
                    );
                }
                catch (Exception failure)
                {
                    if (instanceSpotType is not null)
                        runtime.ReportInstanceSpotFailure(
                            snapshot.RouterChannelId,
                            snapshot.NodeRid,
                            snapshot.SpotId,
                            null,
                            true,
                            packetName,
                            failure,
                            requestAdmission
                        );
                    throw;
                }
            },
            cancellationToken
        );
}
