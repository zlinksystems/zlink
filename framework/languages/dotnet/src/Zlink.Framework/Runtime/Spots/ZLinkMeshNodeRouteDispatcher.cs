using System.Runtime.ExceptionServices;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Runtime.Channels;
using Zlink.Framework.Runtime.Dispatch;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Identifiers;
using Zlink.Framework.Runtime.Streams;

namespace Zlink.Framework.Runtime.Spots;

// RouteMesh 10.0.0 node-level inbound dispatch for the MeshNode builder's
// registered handlers (spec server 21-mesh-node + dotnet 02-handler-interfaces):
//   NodeSend / NodeRequest       -> AddRouteMesh(...).AddRouteSendHandler /
//                                   AddRouteRequestHandler
//                                   (IZLinkRouteSendHandler / IZLinkRouteRequestHandler)
//   ChannelSend / ChannelRequest -> ChannelName(...).AddSendHandler /
//                                   AddRequestHandler
//                                   (IZLinkSendHandler / IZLinkRequestHandler),
//                                   selected by the addressed channel name.
//
// Records arrive from the node dispatch pump (ready-record OwnerKind == Node) via
// IZLinkBackendSpotNode.OnNodeRoute. Requests reply through the record's held reply
// token exactly like the per-spot route plane; the reply envelope is the standard
// Response envelope (ZLinkEnvelopeCodec) the route/channel client decodes. Handler
// invocation reuses the existing route/channel handler-invocation paths
// (ZLinkRouteHandlerInvoker for route handlers, the channel dispatch pipelines for
// channel handlers) rather than a parallel implementation.
internal sealed class ZLinkMeshNodeRouteDispatcher
{
    // Node RID-direct route handlers are not channel-scoped; they share one
    // internal registry channel key so the inbound envelope's channel name is not
    // required to match a configured channel.
    private const string NodeRouteChannel = "";

    private static readonly IReadOnlySet<string> EmptyGroups = new HashSet<string>(
        StringComparer.Ordinal
    );

    private readonly ZLinkRouteHandlerRegistry _routeHandlers;
    private readonly ZLinkRouteHandlerInvoker _routeInvoker;
    private readonly ZLinkMeshName _meshName;
    private readonly ZLinkChannelCommandDispatchPipeline _channelCommandPipeline;
    private readonly ZLinkChannelRequestDispatchPipeline _channelRequestPipeline;
    private readonly ZLinkCodecRegistryBuilder _codecs;
    private readonly ZLinkDispatchErrorReporter _dispatchErrors;
    private readonly ZLinkFrameworkRuntime _runtime;
    private readonly ZLinkRuntimeTaskRunner _taskRunner;

    private ZLinkMeshNodeRouteDispatcher(
        ZLinkMeshName meshName,
        ZLinkRouteHandlerRegistry routeHandlers,
        ZLinkRouteHandlerInvoker routeInvoker,
        ZLinkChannelCommandDispatchPipeline channelCommandPipeline,
        ZLinkChannelRequestDispatchPipeline channelRequestPipeline,
        ZLinkCodecRegistryBuilder codecs,
        ZLinkDispatchErrorReporter dispatchErrors,
        ZLinkFrameworkRuntime runtime,
        ZLinkRuntimeTaskRunner taskRunner
    )
    {
        _meshName = meshName;
        _routeHandlers = routeHandlers;
        _routeInvoker = routeInvoker;
        _channelCommandPipeline = channelCommandPipeline;
        _channelRequestPipeline = channelRequestPipeline;
        _codecs = codecs;
        _dispatchErrors = dispatchErrors;
        _runtime = runtime;
        _taskRunner = taskRunner;
    }

    // Builds a dispatcher from the SpotNode's registered node-route and
    // channel-membership handlers, or null when the node has none (nothing to wire).
    public static ZLinkMeshNodeRouteDispatcher? Create(
        IServiceProvider services,
        ZLinkFrameworkRegistration registration,
        ZLinkSpotNodeRegistration spotNode,
        ZLinkFrameworkRuntime runtime,
        ZLinkRuntimeTaskRunner taskRunner
    )
    {
        var descriptors = BuildRouteDescriptors(spotNode);
        if (spotNode.Router is not null)
            descriptors = descriptors.Append(
                ToRouteDescriptor(
                    ZLinkHandlerScanner.CreateExplicitRouteInterfaceDescriptor(
                        typeof(ZLinkRemoteActorReplyRelayHandler),
                        typeof(IZLinkRouteSendHandler<ZLinkRemoteActorReplyRelay>),
                        ZLinkMessageKind.Command,
                        ZLinkRemoteActorReplyProtocol.PacketName
                    )
                )
            );
        var routeDescriptors = descriptors.ToArray();
        var channelEndpoints = BuildChannelEndpoints(registration, spotNode).ToArray();
        if (routeDescriptors.Length == 0 && channelEndpoints.Length == 0)
            return null;

        foreach (
            var descriptor in routeDescriptors.Where(static descriptor =>
                descriptor.Kind == ZLinkMessageKind.Request
            )
        )
            descriptor.ReplyHeader = ZLinkEnvelopeCodec.PrepareResponse(
                descriptor.RouterChannelId,
                descriptor.ReplyType,
                registration.Codecs
            );
        foreach (
            var endpoint in channelEndpoints.Where(static endpoint =>
                endpoint.Kind == ZLinkMessageKind.Request
            )
        )
            endpoint.ReplyHeader = ZLinkEnvelopeCodec.PrepareResponse(
                endpoint.ExplicitChannelName ?? string.Empty,
                endpoint.ReplyType,
                registration.Codecs
            );

        ZLinkScopedHandlerInstanceOwner.Prepare(
            services,
            routeDescriptors
                .Select(static descriptor => descriptor.HandlerType)
                .Concat(channelEndpoints.Select(static endpoint => endpoint.DeclaringType))
        );

        var dispatchErrors = new ZLinkDispatchErrorReporter(
            registration.DispatchOptions,
            ZLinkMessageFlowTracer.GetLogger(runtime.Services),
            runtime
        );

        var routeHandlers = new ZLinkRouteHandlerRegistry(routeDescriptors);

        // The channel pipelines are always built (registry may be empty) so a
        // channel record addressed to a channel with no matching handler yields a
        // proper "handler not registered" error reply instead of a silent drop.
        var handlerRegistry = new ZLinkHandlerRegistry(channelEndpoints);
        var handlerDispatcher = new ZLinkHandlerDispatcher(
            services.GetRequiredService<IServiceScopeFactory>(),
            registration,
            dispatchErrors
        );
        var routeInvoker = new ZLinkRouteHandlerInvoker(handlerDispatcher, registration.Codecs);
        var commandPipeline = new ZLinkChannelCommandDispatchPipeline(
            spotNode.SpotNodeName,
            handlerRegistry,
            handlerDispatcher,
            static _ => EmptyGroups,
            dispatchErrors,
            registration.Codecs
        );
        var requestPipeline = new ZLinkChannelRequestDispatchPipeline(
            spotNode.SpotNodeName,
            handlerRegistry,
            handlerDispatcher,
            static _ => EmptyGroups,
            registration.Codecs,
            dispatchErrors
        );

        return new ZLinkMeshNodeRouteDispatcher(
            ZLinkMeshName.FromBoundary(spotNode.SpotNodeName, nameof(spotNode)),
            routeHandlers,
            routeInvoker,
            commandPipeline,
            requestPipeline,
            registration.Codecs,
            dispatchErrors,
            runtime,
            taskRunner
        );
    }

    // Standalone ingress uses the runtime task owner. The mesh pump instead calls
    // DispatchBatchAsync in its existing mailbox claim turn and retains async results.
    public void Dispatch(ZLinkBackendRouteReceived received)
    {
        if (!TryDispatch(received))
            received.Dispose();
    }

    internal async ValueTask DispatchBatchAsync(
        IReadOnlyList<ZLinkBackendRouteReceived> batch,
        CancellationToken cancellationToken
    )
    {
        List<Task>? pending = null;
        for (var index = 0; index < batch.Count; index++)
        {
            var received = batch[index];
            var invocation = DispatchAsync(received, null, cancellationToken);
            if (invocation.IsCompletedSuccessfully)
                invocation.GetAwaiter().GetResult();
            else
                (pending ??= []).Add(invocation.AsTask());
        }

        if (pending is not null)
            await Task.WhenAll(pending).ConfigureAwait(false);
    }

    internal bool TryDispatch(ZLinkBackendRouteReceived received) =>
        _taskRunner.TryRunDetached(
            "mesh-node-route-dispatch",
            ct => DispatchBatchAsync([received], ct)
        );

    internal async ValueTask DispatchAsync(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader? decodedHeader,
        CancellationToken cancellationToken
    )
    {
        using var applicationAdmission = received.ApplicationJobAdmission is { } queuedAdmission
            ? ZLinkApplicationJobQueueInvocation.Enter(queuedAdmission)
            : null;
        using (received)
        {
            if (received.PartCount == 0)
            {
                HandleProtocolError(received, ZLinkEnvelopeCodec.MissingHeader());
                return;
            }

            ZLinkEnvelopeHeader header;
            try
            {
                header =
                    decodedHeader
                    ?? (
                        received.ApplicationPayloadView is { } view
                            ? ZLinkEnvelopeCodec.DecodeHeader(
                                view,
                                _dispatchErrors.Flow.CaptureEnabled
                            )
                            : ZLinkEnvelopeCodec.DecodeHeader(
                                received.Parts,
                                _dispatchErrors.Flow.CaptureEnabled
                            )
                    );
                ZLinkEnvelopeCodec.ValidateDispatchHeader(header);
            }
            catch (ZLinkEnvelopeProtocolException protocolError)
            {
                HandleProtocolError(received, protocolError);
                return;
            }

            received.StartHandler(header.MessageName);
            using var flow = ZLinkFlowContext.Enter(
                header.FlowId,
                header.FlowOrigin,
                _dispatchErrors.Flow.CaptureEnabled,
                ZLinkFlowOrigin.Inbound
            );

            if (
                received.ChannelName is not null
                && header.Kind is ZLinkMessageKind.Command or ZLinkMessageKind.Request
            )
            {
                if (ZLinkFlowContext.Current is { } current)
                {
                    header.FlowId = current.FlowId;
                    header.FlowOrigin = current.Origin;
                }
                var scope = new ZLinkDispatchFlowScope(
                    ZLinkDispatchErrorSurface.RouteMeshChannel,
                    _dispatchErrors.Flow.CaptureEnabled,
                    header.Kind == ZLinkMessageKind.Request
                        ? ZLinkDispatchMessageKind.Request
                        : ZLinkDispatchMessageKind.Send,
                    header.MessageName,
                    received.ChannelName,
                    header.ContentType,
                    header.CorrelationId
                );
                scope.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Received);
                scope.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Admitted);
            }

            var infrastructure = IsInfrastructureRelay(received, header);
            var admission = infrastructure
                ? new ZLinkInboundOperationAdmission(
                    true,
                    ZLinkFrameworkRuntime.ZLinkRuntimeOperationLease.None
                )
                //  This dispatcher only invokes registered channel and node
                //  route handlers. Neither is object work, so an expired owner
                //  lease must not turn them away (spec 21 §4).
                : (
                    await _runtime
                        .TryAdmitInboundOperationAsync(
                            header.Kind == ZLinkMessageKind.Request,
                            ownsObjectWork: false
                        )
                        .ConfigureAwait(false)
                ).EnterInbound();
            if (!admission.Accepted)
            {
                //  With ownsObjectWork false the only refusal here is the drain
                //  seal, which spec 06 §13.1 classifies as `ShuttingDown` -
                //  new admission closed by host shutdown - rather than
                //  `Rejected`, which is an application policy decision. The
                //  distinction is what lets a select-one caller reselect.
                if (header.Kind == ZLinkMessageKind.Request)
                    // Sealed admission is framework-generated (zlink.origin
                    // marker on the resulting error reply).
                    await ReplyErrorAsync(
                            received,
                            header,
                            new ZLinkFrameworkException(
                                ZLinkFrameworkErrorKind.ShuttingDown,
                                "MeshNode application admission is sealed for drain."
                            )
                            {
                                Origin = ZLinkErrorOrigin.Framework,
                            },
                            cancellationToken
                        )
                        .ConfigureAwait(false);
                return;
            }

            using (admission.Lease)
            {
                if (received.ChannelName is { } channelName)
                    await DispatchChannelAsync(received, channelName, header, cancellationToken)
                        .ConfigureAwait(false);
                else if (received.ApplicationPayloadView is { } payloadView)
                    await DispatchNodeRouteAsync(
                            received,
                            header,
                            received.Parts,
                            cancellationToken,
                            payloadView
                        )
                        .ConfigureAwait(false);
                else
                    await DispatchNodeRouteAsync(
                            received,
                            header,
                            received.Parts,
                            cancellationToken
                        )
                        .ConfigureAwait(false);
            }
        }
    }

    private static bool IsInfrastructureRelay(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header
    ) =>
        received.ChannelName is null
        && header.Kind == ZLinkMessageKind.Command
        && header.MessageName == ZLinkRemoteActorReplyProtocol.PacketName;

    private async ValueTask DispatchNodeRouteAsync(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        IReadOnlyList<Message> parts,
        CancellationToken cancellationToken,
        ZLinkMultipartPayloadView? payloadView = null
    )
    {
        var isRequest = header.Kind == ZLinkMessageKind.Request;
        var sourceRid = received.SourceNodeRid ?? default;
        var scope = CreateScope(header, isRequest);
        scope.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Received);

        if (
            !_routeHandlers.TryGet(
                NodeRouteChannel,
                isRequest ? ZLinkMessageKind.Request : ZLinkMessageKind.Command,
                header.MessageName,
                out var descriptor
            ) || descriptor is null
        )
        {
            if (isRequest)
            {
                // Route resolution failure is framework-generated (zlink.origin
                // marker on the resulting error reply).
                var error = new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.NotFound,
                    $"No node route request handler is registered for '{header.MessageName}'."
                )
                {
                    Origin = ZLinkErrorOrigin.Framework,
                };
                scope.HandlerMissing(_dispatchErrors, ZLinkDispatchErrorAction.ReplyError, error);
                await ReplyErrorAsync(received, header, error, cancellationToken)
                    .ConfigureAwait(false);
            }
            else
            {
                scope.Dropped(_dispatchErrors);
            }

            return;
        }

        if (!isRequest)
        {
            try
            {
                await _routeInvoker
                    .InvokeSendAsync(
                        descriptor,
                        _meshName.Value,
                        sourceRid,
                        header,
                        parts,
                        payloadView,
                        cancellationToken,
                        received.Metadata,
                        received.ReceivedAt,
                        scope,
                        _dispatchErrors
                    )
                    .ConfigureAwait(false);
            }
            catch (Exception ex)
            {
                scope.DispatchFailure(_dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
            }

            return;
        }

        object? message;
        ZLinkFrameworkException? decodeError;
        var decoded = payloadView is { } requestView
            ? scope.TryDecode(
                requestView,
                descriptor.MessageType,
                header.ContentType,
                _codecs,
                _dispatchErrors,
                ZLinkDispatchErrorAction.ReplyError,
                "node route request",
                out message,
                out decodeError
            )
            : scope.TryDecode(
                parts,
                descriptor.MessageType,
                header.ContentType,
                _codecs,
                _dispatchErrors,
                ZLinkDispatchErrorAction.ReplyError,
                "node route request",
                out message,
                out decodeError
            );
        if (!decoded)
        {
            await ReplyErrorAsync(received, header, decodeError!, cancellationToken)
                .ConfigureAwait(false);
            return;
        }

        // Decoding a raw Message from the view copies it, so this turn owns the copy
        // until the reply is written; from parts it is the received part itself.
        using var ownedRequest = payloadView is not null ? message as Message : null;
        ZLinkRouteHandlerReply reply = default;
        Exception? failure = null;
        try
        {
            reply = await _routeInvoker
                .InvokeRequestAsync(
                    descriptor,
                    _meshName.Value,
                    sourceRid,
                    header,
                    message,
                    cancellationToken,
                    received.Metadata,
                    received.ReceivedAt
                )
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            failure = ex;
        }

        // A reply that cannot be encoded is a handler failure.
        failure ??= EncodeAndSubmit(
            received,
            ZLinkChannelReplyWriter.CreateReplyHeader(
                ZLinkMessageKind.Response,
                header.ChannelName,
                header,
                descriptor.ReplyHeader
            ),
            reply.Message,
            reply.MessageType
        );
        if (failure is not null)
        {
            await ReplyErrorAsync(received, header, failure, cancellationToken)
                .ConfigureAwait(false);
            scope.DispatchFailure(_dispatchErrors, ZLinkDispatchErrorAction.ReplyError, failure);
            return;
        }

        scope.Trace(_dispatchErrors, ZLinkMessageFlowOutcome.Replied);
    }

    private async ValueTask DispatchChannelAsync(
        ZLinkBackendRouteReceived received,
        string channelName,
        ZLinkEnvelopeHeader header,
        CancellationToken cancellationToken
    )
    {
        var metadata = header.Metadata is { Count: > 0 } values
            ? new ZLinkMessageMetadata(values)
            : ZLinkMessageMetadata.Empty;
        switch (header.Kind)
        {
            case ZLinkMessageKind.Request:
                if (received.ApplicationPayloadView is { } requestView)
                    await _channelRequestPipeline
                        .DispatchAsync(
                            channelName,
                            requestView,
                            ZLinkDispatchHeader.From(header),
                            (Self: this, received, cancellationToken),
                            static (s, replyHeader, reply, replyType) =>
                                s.Self.SubmitEnvelopeAsync(
                                    s.received,
                                    in replyHeader,
                                    reply,
                                    replyType,
                                    s.cancellationToken
                                ),
                            static (s, errorHeader) =>
                                s.Self.SubmitEnvelopeAsync(
                                    s.received,
                                    in errorHeader,
                                    null,
                                    null,
                                    s.cancellationToken
                                ),
                            cancellationToken,
                            metadata,
                            received.SourceNodeRid,
                            received.ReceivedAt
                        )
                        .ConfigureAwait(false);
                else
                    await _channelRequestPipeline
                        .DispatchAsync(
                            channelName,
                            received.Parts,
                            header,
                            (Self: this, received, cancellationToken),
                            static (s, replyHeader, reply, replyType) =>
                                s.Self.SubmitEnvelopeAsync(
                                    s.received,
                                    replyHeader,
                                    reply,
                                    replyType,
                                    s.cancellationToken
                                ),
                            static (s, errorHeader) =>
                                s.Self.SubmitEnvelopeAsync(
                                    s.received,
                                    errorHeader,
                                    null,
                                    null,
                                    s.cancellationToken
                                ),
                            cancellationToken,
                            metadata,
                            received.SourceNodeRid,
                            received.ReceivedAt
                        )
                        .ConfigureAwait(false);
                return;
            case ZLinkMessageKind.Command:
                if (received.ApplicationPayloadView is { } commandView)
                    await _channelCommandPipeline
                        .DispatchAsync(
                            channelName,
                            commandView,
                            header,
                            cancellationToken,
                            metadata,
                            received.SourceNodeRid,
                            received.ReceivedAt
                        )
                        .ConfigureAwait(false);
                else
                    await _channelCommandPipeline
                        .DispatchAsync(
                            channelName,
                            received.Parts,
                            header,
                            cancellationToken,
                            metadata,
                            received.SourceNodeRid,
                            received.ReceivedAt
                        )
                        .ConfigureAwait(false);
                return;
        }
    }

    private ValueTask ReplyErrorAsync(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader requestHeader,
        Exception exception,
        CancellationToken cancellationToken
    ) =>
        SubmitEnvelopeAsync(
            received,
            ZLinkChannelReplyWriter.CreateErrorHeader(
                requestHeader.ChannelName,
                requestHeader,
                exception
            ),
            null,
            null,
            cancellationToken
        );

    private async ValueTask SubmitEnvelopeAsync(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType,
        CancellationToken cancellationToken
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        SubmitEnvelopeUnreserved(received, in write, body, bodyType);
        await ValueTask.CompletedTask;
    }

    private ValueTask SubmitEnvelopeAsync(
        ZLinkBackendRouteReceived received,
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType,
        CancellationToken cancellationToken
    )
    {
        SubmitEnvelopeUnreserved(received, in header, body, bodyType);
        return ValueTask.CompletedTask;
    }

    private void SubmitEnvelopeUnreserved(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        SubmitEnvelopeUnreserved(received, in write, body, bodyType);
    }

    private void SubmitEnvelopeUnreserved(
        ZLinkBackendRouteReceived received,
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType
    )
    {
        ZLinkApplicationJobQueueInvocation.ReleaseForHandlerStart();
        if (EncodeAndSubmit(received, in header, body, bodyType) is { } failure)
            ExceptionDispatchInfo.Throw(failure);
    }

    private Exception? EncodeAndSubmit(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        object? body,
        Type? bodyType
    )
    {
        var write = ZLinkEnvelopeHeaderWrite.From(header);
        return EncodeAndSubmit(received, in write, body, bodyType);
    }

    // Returns the failure to encode; a failure to submit is thrown.
    private Exception? EncodeAndSubmit(
        ZLinkBackendRouteReceived received,
        in ZLinkEnvelopeHeaderWrite header,
        object? body,
        Type? bodyType
    )
    {
        if (!received.CanReply)
            return null;
        if (received.NativeApplicationReply is { } nativeReply)
        {
            Message record;
            try
            {
                record = ZLinkEnvelopeCodec.WriteMultipart(
                    in header,
                    body,
                    bodyType,
                    _codecs,
                    nativeReply,
                    static (target, encodedHeader, payload) => target.Encode(encodedHeader, payload)
                );
            }
            catch (Exception ex)
            {
                return ex;
            }
            using (record)
                ZLinkSpotReplySubmitter.EnsureSubmitted(nativeReply.Submit(record));
            return null;
        }

        IReadOnlyList<Message> replyParts;
        try
        {
            replyParts = ZLinkEnvelopeCodec.EncodeParts(in header, body, bodyType, _codecs);
        }
        catch (Exception ex)
        {
            return ex;
        }
        ZLinkSpotReplySubmitter.SubmitAndDispose(received, replyParts);
        return null;
    }

    private void HandleProtocolError(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeProtocolException protocolError
    )
    {
        var header = protocolError.Header;
        var isRequest = received.RequestSeq.HasValue || received.CanReply;
        var canReply =
            isRequest && received.CanReply && ZLinkEnvelopeCodec.CanCorrelateReply(header);
        if (_dispatchErrors.Enabled)
        {
            // Keep whatever flow the invalid frame carried in readable form,
            // but never fabricate a fresh id for its failure record (spec 27 §7).
            var validFlow = ZLinkEnvelopeCodec.ValidFlow(header);
            using var flow = ZLinkFlowContext.Enter(
                validFlow.FlowId,
                validFlow.FlowOrigin,
                _dispatchErrors.Flow.CaptureEnabled,
                ZLinkFlowOrigin.Inbound,
                createIfAbsent: false
            );
            _dispatchErrors.Report(
                new ZLinkDispatchFailure(
                    ZLinkDispatchErrorSurface.RouteMeshChannel,
                    isRequest ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
                    ZLinkDispatchErrorReason.InvalidFrame,
                    canReply ? ZLinkDispatchErrorAction.ReplyError : ZLinkDispatchErrorAction.Drop,
                    header.MessageName,
                    received.ChannelName ?? string.Empty,
                    CorrelationId: header.CorrelationId,
                    Exception: protocolError
                )
            );
        }
        if (!canReply)
            return;

        SubmitEnvelopeUnreserved(
            received,
            ZLinkChannelReplyWriter.CreateProtocolErrorHeader(
                received.ChannelName ?? string.Empty,
                header,
                protocolError.Message
            ),
            null,
            null
        );
    }

    private ZLinkDispatchFlowScope CreateScope(ZLinkEnvelopeHeader header, bool isRequest)
    {
        return new ZLinkDispatchFlowScope(
            ZLinkDispatchErrorSurface.RouteMeshChannel,
            _dispatchErrors.Flow.CaptureEnabled,
            isRequest ? ZLinkDispatchMessageKind.Request : ZLinkDispatchMessageKind.Send,
            header.MessageName,
            header.ChannelName,
            header.ContentType,
            header.CorrelationId
        );
    }

    private static IEnumerable<ZLinkRouteHandlerDescriptor> BuildRouteDescriptors(
        ZLinkSpotNodeRegistration spotNode
    )
    {
        foreach (var handler in spotNode.RouteSendHandlers)
        {
            var handlerInterface = typeof(IZLinkRouteSendHandler<>).MakeGenericType(
                handler.MessageType
            );
            yield return ToRouteDescriptor(
                ZLinkHandlerScanner.CreateExplicitRouteInterfaceDescriptor(
                    handler.HandlerType,
                    handlerInterface,
                    ZLinkMessageKind.Command,
                    handler.PacketName
                )
            );
        }

        foreach (var handler in spotNode.RouteRequestHandlers)
        {
            var handlerInterface = typeof(IZLinkRouteRequestHandler<,>).MakeGenericType(
                handler.MessageType,
                handler.ReplyType!
            );
            yield return ToRouteDescriptor(
                ZLinkHandlerScanner.CreateExplicitRouteInterfaceDescriptor(
                    handler.HandlerType,
                    handlerInterface,
                    ZLinkMessageKind.Request,
                    handler.PacketName
                )
            );
        }
    }

    private static ZLinkRouteHandlerDescriptor ToRouteDescriptor(
        ZLinkRouteHandlerEndpointDescriptor endpoint
    )
    {
        return new ZLinkRouteHandlerDescriptor(
            endpoint.Kind,
            NodeRouteChannel,
            endpoint.MessageName,
            endpoint.DeclaringType,
            endpoint.MessageType,
            endpoint.ReplyType,
            endpoint.Invoker
        )
        {
            TypedInvoker = endpoint.TypedInvoker,
        };
    }

    private static IEnumerable<ZLinkHandlerEndpointDescriptor> BuildChannelEndpoints(
        ZLinkFrameworkRegistration registration,
        ZLinkSpotNodeRegistration spotNode
    )
    {
        foreach (var membership in spotNode.ChannelMemberships)
        {
            if (!membership.IsServer)
                continue;

            foreach (var endpoint in registration.ScannedHandlerCatalog.ChannelEndpoints)
                if (
                    endpoint.Groups.Any(membership.HandlerGroups.Contains)
                    && endpoint.Kind is ZLinkMessageKind.Command or ZLinkMessageKind.Request
                )
                    yield return endpoint with
                    {
                        ExplicitChannelName = membership.ChannelName,
                    };

            foreach (var handler in membership.SendHandlers)
            {
                var handlerInterface = typeof(IZLinkSendHandler<>).MakeGenericType(
                    handler.MessageType
                );
                yield return ZLinkHandlerScanner.CreateExplicitInterfaceDescriptor(
                    handler.HandlerType,
                    handlerInterface,
                    ZLinkMessageKind.Command,
                    membership.ChannelName,
                    handler.PacketName
                );
            }

            foreach (var handler in membership.RequestHandlers)
            {
                var handlerInterface = typeof(IZLinkRequestHandler<,>).MakeGenericType(
                    handler.MessageType,
                    handler.ReplyType!
                );
                yield return ZLinkHandlerScanner.CreateExplicitInterfaceDescriptor(
                    handler.HandlerType,
                    handlerInterface,
                    ZLinkMessageKind.Request,
                    membership.ChannelName,
                    handler.PacketName
                );
            }
        }
    }
}
