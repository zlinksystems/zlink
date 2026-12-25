using System.Diagnostics;
using Systems.Zlink.Stream.Connector.Runtime;
using Zlink.Framework.Runtime.Backend.DotNet.Mappings;

namespace Zlink.Framework.Runtime.Actors;

internal sealed class ZLinkActorClient(ZLinkFrameworkRuntime runtime) : IZLinkActorClient
{
    public IZLinkActorSendCall SendToActor<TMessage>(string actorId, TMessage message)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        return new ZLinkActorSendCall<TMessage>(this, actorId, message);
    }

    public IZLinkActorRequestCall RequestToActor<TRequest>(string actorId, TRequest request)
    {
        ArgumentException.ThrowIfNullOrWhiteSpace(actorId);
        return new ZLinkActorRequestCall<TRequest>(this, actorId, request);
    }

    internal IZLinkActorSendCall SendToActorExact<TMessage>(
        string meshName,
        ActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        TMessage message
    ) =>
        new ZLinkActorSendCall<TMessage>(
            this,
            actor.ActorId,
            message,
            new ResolvedActorRoute(
                meshName,
                actor,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            )
        );

    internal IZLinkActorRequestCall RequestToActorExact<TRequest>(
        string meshName,
        ActorRef actor,
        ulong targetNodeGeneration,
        ulong authorityOwnerGeneration,
        ulong ownerLeaseGeneration,
        TRequest request
    ) =>
        new ZLinkActorRequestCall<TRequest>(
            this,
            actor.ActorId,
            request,
            new ResolvedActorRoute(
                meshName,
                actor,
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            )
        );

    private async ValueTask<ZLinkOneWaySubmitResult> SubmitSendAsync<TMessage>(
        string actorId,
        string packetName,
        TMessage message,
        ZLinkCallMetadata? metadata,
        ResolvedActorRoute? fixedRoute = null,
        IZLinkAdmittedCallClaim? call = null
    )
    {
        using var operation = (
            await runtime.AdmitOperationAsync(boundExecution: true).ConfigureAwait(false)
        ).Enter();
        // Spec 06-framework-api §7: a call is used only once admission accepts it.
        call?.ClaimAfterAdmission();
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        var cancellationToken = runtime.ShutdownToken;
        var route =
            fixedRoute
            ?? await ResolveActorRouteAsync(actorId, cancellationToken).ConfigureAwait(false);
        var actor = route.ActorRef;
        var meshName = route.MeshName;
        var targetNodeGeneration = route.TargetNodeGeneration;
        var authorityOwnerGeneration = route.AuthorityOwnerGeneration;
        var ownerLeaseGeneration = route.OwnerLeaseGeneration;
        var nodeRuntime = runtime.GetMeshNodeRuntime(meshName);
        if (authorityOwnerGeneration != 0)
            nodeRuntime.ObserveActorAuthority(
                actor.ToBackend(),
                targetNodeGeneration,
                authorityOwnerGeneration,
                ownerLeaseGeneration
            );
        EnsureRouteAvailable(nodeRuntime, actor);
        var parts = CreatePacketParts(
            route,
            ZlinkStreamMessageKind.Send,
            null,
            packetName,
            message,
            metadata
        );
        try
        {
            TraceSent(actor, packetName, parts, ZLinkDispatchMessageKind.ActorSend);
            var result = await nodeRuntime
                .SendToActorAsync(actor.ToBackend(), parts, cancellationToken)
                .ConfigureAwait(false);
            if (result.Status == ZLinkOneWaySubmitStatus.TargetNotFound)
                DecideActorRouteInvalidation(
                    actorId,
                    route,
                    ZLinkSubmitFailureMapper.CreateException(SubmitResult.NotFound, "Actor send")
                );
            return result;
        }
        catch (ZLinkFrameworkException failure)
            when (ZLinkMeshCallSupport.TryMapSubmitFailure(failure, out var failed))
        {
            DecideActorRouteInvalidation(actorId, route, failure);
            return failed;
        }
    }

    private void ClaimRequestSubmission(ref ZLinkCallSubmissionGate submission) =>
        submission.ClaimRequest(runtime);

    private async ValueTask<TReply> RequestAsync<TRequest, TReply>(
        string actorId,
        string packetName,
        TRequest request,
        TimeSpan? timeout,
        ZLinkCallMetadata? metadata,
        CancellationToken cancellationToken,
        ResolvedActorRoute? fixedRoute = null,
        ZLinkRequestAdmission? requestAdmission = null
    )
    {
        using var flow = ZLinkFlowContext.EnterCurrentOrCreate(
            ZLinkFlowOrigin.Application,
            runtime.Flow.CaptureEnabled
        );
        var terminal = runtime.Flow.CaptureEnabled
            ? new ActorRequestTerminalTrace(runtime.Flow, actorId, packetName)
            : null;
        Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode owner;
        try
        {
            owner = runtime.GetActorClientSpotNodeRuntime().Node.RequestOperations;
            var result = await owner
                .RunDeadlineRequestAsync<TReply>(
                    timeout ?? runtime.Registration.DefaultRequestTimeout,
                    cancellationToken,
                    completion =>
                    {
                        if (completion.Result != RequestResult.Ok)
                            throw new ZlinkRequestException(
                                (ZlinkRequestException.ErrorCode)(int)completion.Result
                            );
                        try
                        {
                            return ZLinkActorReplyDecoder.Decode<TReply>(
                                completion.Parts,
                                runtime.Flow.CaptureEnabled,
                                runtime.Registration.Codecs
                            );
                        }
                        finally
                        {
                            ZLinkMessageParts.DisposeAll(completion.Parts);
                        }
                    },
                    (pending, terminalTask) => ProduceAsync(pending),
                    kind: MeshOperationKind.ActorRequest,
                    mapFailure: MapActorRequestFailure,
                    requestAdmission: requestAdmission
                )
                .ConfigureAwait(false);
            terminal?.Succeeded();
            return result;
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

        async Task ProduceAsync(
            Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode.PendingOperation<TReply> pending
        )
        {
            using var operation = (
                await runtime
                    .AdmitOperationAsync(countAsRequest: true, boundExecution: true)
                    .ConfigureAwait(false)
            ).Enter();
            pending.Token.ThrowIfCancellationRequested();
            var route =
                fixedRoute
                ?? await ResolveActorRouteAsync(actorId, pending.Token).ConfigureAwait(false);
            var actor = route.ActorRef;
            var meshName = route.MeshName;
            var targetNodeGeneration = route.TargetNodeGeneration;
            var authorityOwnerGeneration = route.AuthorityOwnerGeneration;
            var ownerLeaseGeneration = route.OwnerLeaseGeneration;
            var nodeRuntime = await GetActorSpotNodeAsync(meshName, pending.Token)
                .ConfigureAwait(false);
            await owner
                .BindActorRequestSourceAsync(pending, nodeRuntime.Node.RequestOperations)
                .ConfigureAwait(false);
            if (authorityOwnerGeneration != 0)
                nodeRuntime.ObserveActorAuthority(
                    actor.ToBackend(),
                    targetNodeGeneration,
                    authorityOwnerGeneration,
                    ownerLeaseGeneration
                );
            EnsureRouteAvailable(nodeRuntime, actor);
            var node = nodeRuntime.Node;
            pending.Token.ThrowIfCancellationRequested();
            var remainingTimeout = owner.RemainingTimeout(pending);
            var parts = CreatePacketParts(
                route,
                ZlinkStreamMessageKind.Request,
                new ZlinkStreamRequestSeq(1),
                packetName,
                request,
                metadata,
                terminal
            );
            var header = ZLinkStreamProtocolDefaults.DecodeHeader(parts[0].AsReadOnlyMemory());
            terminal?.SetRoute(meshName, actor.NodeRid.ToString(), header.CorrelationId);
            TraceSent(actor, packetName, parts, ZLinkDispatchMessageKind.ActorRequest);
            try
            {
                SubmitActorRequest<TReply>(
                    node,
                    actor.ToBackend(),
                    parts,
                    remainingTimeout,
                    cancellationToken,
                    actorId,
                    route,
                    requestAdmission: requestAdmission,
                    operation: pending,
                    operationOwner: owner
                );
            }
            finally
            {
                ZLinkMessageParts.DisposeAll(parts);
            }
        }
    }

    private async ValueTask<ResolvedActorRoute> ResolveActorRouteAsync(
        string actorId,
        CancellationToken cancellationToken
    )
    {
        var rows =
            runtime.Services.GetService(typeof(ZLinkStoreLocationResolvers))
            as ZLinkStoreLocationResolvers;
        if (rows is null)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.InvalidOperation,
                "Actor direct messaging requires a Location Store."
            );
        var resolution = await rows.ResolveActorRowWithStatusAsync(
                new ZLinkActorLocationKey(actorId),
                cancellationToken
            )
            .ConfigureAwait(false);
        if (resolution.Row is null)
        {
            var kind =
                resolution.Kind == ZLinkLocationResolutionKind.KnownUnavailable
                    ? ZLinkFrameworkErrorKind.Unavailable
                    : ZLinkFrameworkErrorKind.NotFound;
            throw new ZLinkFrameworkException(
                kind,
                kind == ZLinkFrameworkErrorKind.Unavailable
                    ? $"Actor route '{actorId}' is currently unavailable."
                    : $"Actor route '{actorId}' was not found."
            );
        }
        var row = resolution.Row;
        return new ResolvedActorRoute(
            row.MeshName,
            row.ActorRef,
            row.OwnerNodeGeneration,
            row.AuthorityOwnerGeneration,
            checked((ulong)row.LeaseGeneration)
        );
    }

    internal static TimeSpan? RemainingTimeout(
        TimeSpan? timeout,
        long started,
        TimeProvider? timeProvider = null
    )
    {
        if (timeout is null)
            return null;
        var remaining =
            timeout.Value - (timeProvider ?? TimeProvider.System).GetElapsedTime(started);
        if (remaining <= TimeSpan.Zero)
            throw new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.DeadlineExceeded,
                "Actor request timed out before transport delivery.",
                ZLinkRetryAdvice.RetryAfterBackoff
            );
        return remaining;
    }

    // Stale-route judgement (C++ channel_runtime route reply contract): a
    // remote error reply is a stale-route signal only when the framework
    // produced it (zlink.origin=framework marker, carried here as
    // ZLinkErrorOrigin.Framework). An application handler's NotFound or
    // Unavailable must not invalidate the cached route. Local failures
    // (Unspecified origin: resolution, transport) keep invalidating as before.
    private static bool IsStaleRoute(ZLinkFrameworkException failure) =>
        failure.Kind is ZLinkFrameworkErrorKind.NotFound or ZLinkFrameworkErrorKind.Unavailable
        && failure.Origin != ZLinkErrorOrigin.Application;

    private void TraceSent(
        ActorRef actor,
        string packetName,
        IReadOnlyList<Message> parts,
        ZLinkDispatchMessageKind messageKind
    )
    {
        if (!runtime.Flow.Enabled(ZLinkMessageFlowOutcome.Sent))
            return;

        var header = ZLinkStreamProtocolDefaults.DecodeHeader(parts[0].AsReadOnlyMemory());
        runtime.Flow.Trace(
            new ZLinkMessageFlowEvent(
                ZLinkMessageFlowOutcome.Sent,
                ZLinkDispatchErrorSurface.SpotActor,
                messageKind,
                packetName,
                CorrelationId: header.CorrelationId,
                ActorId: actor.ActorId
            )
        );
    }

    private void SubmitActorRequest<TReply>(
        IZLinkBackendSpotNode node,
        ZLinkBackendActorRef actor,
        IReadOnlyList<Message> parts,
        TimeSpan? timeout,
        CancellationToken cancellationToken,
        string actorId,
        ResolvedActorRoute route,
        ZLinkRequestAdmission? requestAdmission = null,
        Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode.PendingOperation<TReply>? operation =
            null,
        Zlink.Framework.Runtime.Service.ZLinkManagedMeshNode? operationOwner = null
    )
    {
        var captureFlow = runtime.Flow.CaptureEnabled;
        var codecs = runtime.Registration.Codecs;
        _ = node.RequestToActorAsync<TReply>(
            actor,
            parts,
            timeout,
            cancellationToken,
            reply => ZLinkActorReplyDecoder.Decode<TReply>(reply, captureFlow, codecs),
            MapActorRequestFailure,
            requestAdmission,
            failure => DecideActorRouteInvalidation(actorId, route, failure),
            operation,
            operationOwner
        );
    }

    private static Exception MapActorRequestFailure(Exception failure) =>
        failure switch
        {
            ZlinkSubmitException error => MapSubmitException(error, "Actor request"),
            ZLinkRequestTerminalException terminal => MapRequestException(
                terminal,
                "Actor request"
            ),
            ZlinkRequestException error => MapRequestException(error, "Actor request"),
            _ => failure,
        };

    private void DecideActorRouteInvalidation(
        string actorId,
        ResolvedActorRoute route,
        Exception failure
    )
    {
        var mappedFailure = MapActorRequestFailure(failure);
        if (
            mappedFailure is not ZLinkFrameworkException frameworkFailure
            || !IsStaleRoute(frameworkFailure)
        )
            return;

        if (
            runtime.Services.GetService(typeof(ZLinkStoreLocationResolvers))
            is ZLinkStoreLocationResolvers rows
        )
            rows.InvalidateActorRoute(
                new ZLinkActorLocationKey(actorId),
                route.ActorRef,
                route.TargetNodeGeneration,
                route.AuthorityOwnerGeneration,
                route.OwnerLeaseGeneration
            );
    }

    private async ValueTask<ZLinkSpotNodeRuntime> GetActorSpotNodeAsync(
        string meshName,
        CancellationToken cancellationToken
    )
    {
        await runtime.EnsureStartedStateAsync(cancellationToken).ConfigureAwait(false);
        return runtime.GetMeshNodeRuntime(meshName);
    }

    private static void EnsureRouteAvailable(ZLinkSpotNodeRuntime node, ActorRef actor)
    {
        if (
            actor.NodeRid == node.Node.RoutingId
            || !node.IsExplicitManualRouterRouteDisconnected(actor.NodeRid)
        )
            return;

        throw new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.Unavailable,
            $"Actor route to node '{actor.NodeRid}' is not connected.",
            ZLinkRetryAdvice.RetryAfterBackoff
        );
    }

    private IReadOnlyList<Message> CreatePacketParts<TMessage>(
        in ResolvedActorRoute route,
        ZlinkStreamMessageKind kind,
        ZlinkStreamRequestSeq? requestSeq,
        string packetName,
        TMessage message,
        ZLinkCallMetadata? callMetadata = null,
        IZLinkRequestTerminalTrace? terminal = null
    )
    {
        var metadata = ZLinkCallMetadata.ToStreamMetadata(callMetadata);
        var flags = requestSeq is null
            ? ZlinkStreamHeaderFlags.None
            : ZlinkStreamHeaderFlags.HasRequestSeq;
        if (metadata.Count != 0)
            flags |= ZlinkStreamHeaderFlags.HasMetadata;
        var correlationId = ZlinkStreamCorrelation.Next();
        var encoded = ZLinkOutboundEncoding.Encode(
            runtime.Flow,
            new ZLinkOutboundMessage(
                ZLinkDispatchErrorSurface.SpotActor,
                kind == ZlinkStreamMessageKind.Send
                    ? ZLinkDispatchMessageKind.ActorSend
                    : ZLinkDispatchMessageKind.ActorRequest,
                packetName,
                MeshName: route.MeshName,
                ActorId: route.ActorRef.ActorId,
                TargetRid: route.ActorRef.NodeRid,
                CorrelationId: correlationId,
                Terminal: terminal
            ),
            (message, runtime.Registration.Codecs),
            static state =>
                ZLinkStreamPacketPayloadCodec.Encode(state.message, typeof(TMessage), state.Codecs)
        );
        var header = new ZlinkStreamHeader(
            kind,
            encoded.Codec,
            flags,
            requestSeq,
            packetName,
            metadata,
            correlationId
        );
        return
        [
            Message.From(ZLinkStreamProtocolDefaults.EncodeHeader(header).Span),
            Message.From(encoded.Payload.Span),
        ];
    }

    private static Exception MapSubmitException(ZlinkSubmitException error, string operationName)
    {
        return error.Result switch
        {
            ZlinkSubmitException.ErrorCode.NotFound => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"{operationName} failed because the actor route was not found.",
                innerException: error
            ),
            _ => ZLinkSubmitFailureMapper.CreateException(error, operationName),
        };
    }

    private static Exception MapRequestException(ZlinkRequestException error, string operationName)
    {
        return error.Result switch
        {
            ZlinkRequestException.ErrorCode.NotFound => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.NotFound,
                $"{operationName} failed because the actor route was not found.",
                innerException: error
            ),
            ZlinkRequestException.ErrorCode.Conflict => new ZLinkFrameworkException(
                ZLinkFrameworkErrorKind.Unavailable,
                $"{operationName} failed because the actor location is stale.",
                ZLinkRetryAdvice.RetryAfterBackoff,
                error
            ),
            _ => ZLinkRequestFailureMapper.CreateCompletionException(
                (RequestResult)(int)error.Result,
                operationName,
                error
            ),
        };
    }

    private sealed class ActorRequestTerminalTrace(
        ZLinkMessageFlowTracer tracer,
        string actorId,
        string packetName
    ) : IZLinkRequestTerminalTrace, IDisposable
    {
        private readonly long _started = Stopwatch.GetTimestamp();
        private string? _meshName;
        private string? _targetRid;
        private string? _correlationId;
        private ZLinkMessageFlowResult _result = ZLinkMessageFlowResult.Failed;
        private int _emitted;

        public void SetRoute(string meshName, string targetRid, string? correlationId)
        {
            _meshName = meshName;
            _targetRid = targetRid;
            _correlationId = correlationId;
        }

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
                    ZLinkDispatchErrorSurface.SpotActor,
                    ZLinkDispatchMessageKind.ActorRequest,
                    packetName,
                    CorrelationId: _correlationId,
                    ActorId: actorId,
                    MeshName: _meshName,
                    TargetRid: _targetRid,
                    DurationSeconds: tracer.DetailedEnabled
                        ? Stopwatch.GetElapsedTime(_started).TotalSeconds
                        : null,
                    Result: _result
                )
            );
        }
    }

    //  An application terminal from an actor reply may carry a fine failure code.
    //  When it refines the coarse terminal it wins over the actor-route special
    //  cases (spec 32-framework-error-model:81-118). The coarse fallbacks
    //  keep a synthetic ZlinkRequestException inner so downstream terminal-shape
    //  probes (e.g. authority-transition conflict) continue to observe it.
    private static Exception MapRequestException(
        ZLinkRequestTerminalException terminal,
        string operationName
    )
    {
        if (ZLinkRequestFailureMapper.ClassifyFineFailure(terminal.FailureErrno) is not null)
            return ZLinkRequestFailureMapper.CreateCompletionException(
                terminal.Result,
                terminal.FailureErrno,
                operationName
            );
        var inner = new ZlinkRequestException(
            (ZlinkRequestException.ErrorCode)(int)terminal.Result
        );
        return MapRequestException(inner, operationName);
    }

    // Lets a one-way call mark itself used inside the submission's own admission.
    private interface IZLinkAdmittedCallClaim
    {
        void ClaimAfterAdmission();
    }

    private sealed class ZLinkActorSendCall<TMessage>(
        ZLinkActorClient client,
        string actorId,
        TMessage message,
        ResolvedActorRoute? fixedRoute = null
    ) : IZLinkActorSendCall, IZLinkAdmittedCallClaim
    {
        private ZLinkCallMetadata? _metadata;
        private ZLinkCallSubmissionGate _submission = new("Actor send");

        public IZLinkActorSendCall Metadata(string key, string value)
        {
            ZLinkCallMetadata.Set(ref _metadata, key, value);
            return this;
        }

        public IZLinkActorSendCall Metadata(ZLinkMessageMetadata metadata)
        {
            ZLinkCallMetadata.Merge(ref _metadata, metadata);
            return this;
        }

        public void ClaimAfterAdmission() => _submission.Claim();

        public ValueTask Async() =>
            client
                .SubmitSendAsync(
                    actorId,
                    ZLinkMessageNameResolver.ResolveFromMessage(message),
                    message,
                    _metadata,
                    fixedRoute,
                    call: this
                )
                .EnsureAcceptedAsync("Actor send", ZLinkFrameworkErrorKind.NotFound);
    }

    private sealed class ZLinkActorRequestCall<TRequest>(
        ZLinkActorClient client,
        string actorId,
        TRequest request,
        ResolvedActorRoute? fixedRoute = null
    ) : IZLinkActorRequestCall
    {
        private ZLinkCallMetadata? _metadata;
        private readonly ZLinkApplicationExecutionScope? _executionScope =
            ZLinkApplicationExecutionContext.Current;
        private readonly ZLinkSerialTurn? _turn = ZLinkSerialTurn.Current;
        private TimeSpan? _timeout;
        private ZLinkCallSubmissionGate _submission = new("Actor request");

        public IZLinkActorRequestCall Timeout(TimeSpan timeout)
        {
            ZLinkRequestTimeoutValidation.Validate(timeout, nameof(timeout));
            _timeout = timeout;
            return this;
        }

        public IZLinkActorRequestCall Metadata(string key, string value)
        {
            ZLinkCallMetadata.Set(ref _metadata, key, value);
            return this;
        }

        public IZLinkActorRequestCall Metadata(ZLinkMessageMetadata metadata)
        {
            ZLinkCallMetadata.Merge(ref _metadata, metadata);
            return this;
        }

        public ZLinkRequest<TReply> Async<TReply>(CancellationToken cancellationToken = default)
        {
            ZLinkApplicationExecutionContext.ValidateActorRequest(
                actorId,
                ZLinkNestedRequestTerminator.Async,
                _executionScope
            );
            return ZLinkRequestAdmission.Run(
                (Call: this, Token: cancellationToken),
                static (state, admission) => state.Call.ExecuteAsync<TReply>(state.Token, admission)
            );
        }

        public ValueTask<TReply> Yield<TReply>(CancellationToken cancellationToken = default)
        {
            _submission.ThrowIfSubmitted();
            ZLinkApplicationExecutionContext.ValidateActorRequest(
                actorId,
                ZLinkNestedRequestTerminator.Yield,
                _executionScope
            );
            return ZLinkApplicationExecutionContext
                .RequireYieldTurn(_turn, "Actor request")
                .YieldFrameworkCallAsync(token => ExecuteAsync<TReply>(token), cancellationToken);
        }

        private ValueTask<TReply> ExecuteAsync<TReply>(
            CancellationToken cancellationToken,
            ZLinkRequestAdmission? requestAdmission = null
        )
        {
            client.ClaimRequestSubmission(ref _submission);
            return client.RequestAsync<TRequest, TReply>(
                actorId,
                ZLinkMessageNameResolver.ResolveFromMessage(request),
                request,
                _timeout,
                _metadata,
                cancellationToken,
                fixedRoute,
                requestAdmission: requestAdmission
            );
        }
    }

    private readonly record struct ResolvedActorRoute(
        string MeshName,
        ActorRef ActorRef,
        ulong TargetNodeGeneration,
        ulong AuthorityOwnerGeneration,
        ulong OwnerLeaseGeneration
    );
}
