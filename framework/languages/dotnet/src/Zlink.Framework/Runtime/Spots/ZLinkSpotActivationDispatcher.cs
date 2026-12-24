using System.Diagnostics;
using Microsoft.Extensions.DependencyInjection;
using Microsoft.Extensions.Logging;
using Microsoft.Extensions.Logging.Abstractions;
using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Dispatch;

namespace Zlink.Framework.Runtime.Spots;

internal sealed class ZLinkSpotActivationDispatcher
{
    private readonly ZLinkSpotActorJoinDispatcher _actorJoinDispatcher;
    private readonly ZLinkActorInboundPipeline _actorPipeline;
    private readonly ZLinkSpotActorPacketDispatcher _actorPacketDispatcher;
    private readonly ZLinkDispatchErrorReporter _dispatchErrors;
    private readonly ILogger<ZLinkSpotActivationDispatcher> _logger;
    private readonly ZLinkSpotRouteDispatcher _routeDispatcher;
    private readonly ZLinkSpotActorMembership actors;
    private readonly string channelName;
    private readonly Func<ZLinkSpotHandlerInvoker> handlerInvoker;
    private readonly IZLinkBackendSpot nativeSpot;
    private readonly ZLinkFrameworkRuntime runtime;
    private readonly ZLinkSpotSubscriptionRegistry subscriptions;

    public ZLinkSpotActivationDispatcher(
        ZLinkFrameworkRuntime runtime,
        IZLinkBackendSpot nativeSpot,
        string channelName,
        string spotId,
        ZLinkSpotPacketRegistry packets,
        ZLinkSpotActorJoinRegistry actorJoins,
        ZLinkSpotActorMembership actors,
        ZLinkSpotSubscriptionRegistry subscriptions,
        Func<ZLinkSpotActorHandlerRegistry?> actorHandlers,
        Func<ZLinkSpotHandlerInvoker> handlerInvoker,
        Func<IZLinkActor, CancellationToken, ValueTask>? commitAcceptedActorJoin = null,
        bool acceptActorJoinWithoutHandler = false
    )
    {
        this.runtime = runtime;
        this.nativeSpot = nativeSpot;
        this.channelName = channelName;
        this.actors = actors;
        this.subscriptions = subscriptions;
        this.handlerInvoker = handlerInvoker;
        var loggerFactory = runtime.Services.GetService<ILoggerFactory>();
        var flowLogger = ZLinkMessageFlowTracer.GetLogger(runtime.Services);
        _logger =
            loggerFactory?.CreateLogger<ZLinkSpotActivationDispatcher>()
            ?? NullLogger<ZLinkSpotActivationDispatcher>.Instance;
        _dispatchErrors = new ZLinkDispatchErrorReporter(
            runtime.Registration.DispatchOptions,
            flowLogger,
            runtime
        );
        _actorPacketDispatcher = new ZLinkSpotActorPacketDispatcher(
            actorHandlers,
            handlerInvoker,
            _dispatchErrors
        );
        _actorPipeline = new ZLinkActorInboundPipeline(
            runtime,
            new ZLinkUserSpotActorInboundEndpoint(actors, _actorPacketDispatcher),
            channelName
        );
        _actorJoinDispatcher = new ZLinkSpotActorJoinDispatcher(
            runtime,
            nativeSpot,
            channelName,
            actorJoins,
            actors,
            handlerInvoker,
            runtime
                .Services.GetService<ILoggerFactory>()
                ?.CreateLogger<ZLinkSpotActorJoinDispatcher>(),
            commitAcceptedActorJoin,
            _dispatchErrors,
            acceptActorJoinWithoutHandler
        );
        _routeDispatcher = new ZLinkSpotRouteDispatcher(
            channelName,
            spotId,
            packets,
            handlerInvoker,
            runtime.Registration.Codecs,
            _dispatchErrors,
            DispatchInternalRoutePacketAsync
        );
    }

    public ZLinkSpotActorPacketDispatcher ActorPackets => _actorPacketDispatcher;

    public async ValueTask<bool> DispatchActorJoinDrainAsync(
        CancellationToken cancellationToken,
        ZLinkSpotSerialExecutor? lifecycleOwner = null
    )
    {
        var startedAt = Stopwatch.GetTimestamp();
        var count = 0;
        long bytes = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(count, bytes, startedAt))
                return true;
            ZLinkBackendActorJoinRequest? request;
            try
            {
                request = nativeSpot.RecvActorJoin(RecvFlags.DontWait);
            }
            catch (ZlinkRecvException ex) when (ex.Result == ZlinkRecvException.ErrorCode.NoData)
            {
                return false;
            }

            if (request is null)
                return false;
            bytes = checked(bytes + ZLinkReceiveBatchBudget.MeasureParts(request.Parts));
            count++;

            try
            {
                if (request.Canonical is not null || lifecycleOwner is null)
                    await _actorJoinDispatcher
                        .DispatchAsync(request, cancellationToken)
                        .ConfigureAwait(false);
                else
                    await lifecycleOwner
                        .ExecuteLifecycleAsync(
                            (_, ct) => _actorJoinDispatcher.DispatchAsync(request, ct),
                            cancellationToken
                        )
                        .ConfigureAwait(false);
            }
            finally
            {
                request.Dispose();
            }
        }
        return false;
    }

    public void AdmitActorFrames(
        ZLinkSpotActorFrameBatch frames,
        Func<ZLinkSpotActorFrameBatch, ZLinkInboundOperationAdmission, bool> enqueue
    ) => _actorPipeline.AdmitInbound(frames, enqueue);

    public async ValueTask DispatchActorFramesAsync(
        ZLinkSpotActorFrameBatch frames,
        ZLinkSpotSerialExecutor executor,
        CancellationToken cancellationToken
    )
    {
        await _actorPipeline
            .DispatchAsync(frames, executor, cancellationToken)
            .ConfigureAwait(false);
    }

    internal Task DispatchOwnedActorFrameAsync(
        ZLinkSpotActorFrameBatch frames,
        Func<ZLinkSpotActorFrame, ZLinkActorReply?, CancellationToken, ValueTask>? complete,
        CancellationToken cancellationToken
    ) => _actorPipeline.DispatchOwnedFrameAsync(frames, complete, cancellationToken);

    public ValueTask DispatchActorReplayFramesAsync(
        ZLinkSpotActorFrameBatch frames,
        Action<long> acknowledgeFrame,
        CancellationToken cancellationToken
    )
    {
        return _actorPipeline.DispatchReplayAsync(frames, acknowledgeFrame, cancellationToken);
    }

    public async ValueTask<bool> DispatchRouteDrainAsync(CancellationToken cancellationToken)
    {
        var startedAt = Stopwatch.GetTimestamp();
        var count = 0;
        long bytes = 0;
        while (!cancellationToken.IsCancellationRequested)
        {
            if (ZLinkReceiveBatchBudget.IsExhausted(count, bytes, startedAt))
                return true;
            var received = nativeSpot.RecvRoute(RecvFlags.DontWait);
            if (received is null)
                return false;

            var recordBytes = ZLinkReceiveBatchBudget.MeasureParts(received.Parts);
            bytes = checked(bytes + recordBytes);
            count++;

            await _routeDispatcher.DispatchAsync(received, cancellationToken).ConfigureAwait(false);
        }
        return false;
    }

    public async ValueTask DispatchRouteAsync(
        ZLinkBackendRouteReceived received,
        CancellationToken cancellationToken
    )
    {
        await _routeDispatcher.DispatchAsync(received, cancellationToken).ConfigureAwait(false);
    }

    private async ValueTask<bool> DispatchInternalRoutePacketAsync(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        CancellationToken cancellationToken
    )
    {
        if (
            !string.Equals(
                header.MessageName,
                ZLinkRemoteActorJoinPackets.RequestPacketName,
                StringComparison.Ordinal
            )
            && !string.Equals(
                header.MessageName,
                ZLinkRemoteActorJoinPackets.AdmissionPacketName,
                StringComparison.Ordinal
            )
            && !string.Equals(
                header.MessageName,
                ZLinkRemoteActorJoinPackets.AdmissionAbortPacketName,
                StringComparison.Ordinal
            )
            && !string.Equals(
                header.MessageName,
                ZLinkRemoteActorJoinPackets.CommitPacketName,
                StringComparison.Ordinal
            )
            && !string.Equals(
                header.MessageName,
                ZLinkRemoteActorJoinPackets.HandoffCompletionPacketName,
                StringComparison.Ordinal
            )
        )
            return false;

        if (received.Parts.Count < 2)
        {
            ReplyInternalRouteError(
                received,
                header,
                new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.ProtocolError,
                    "Remote actor join request body part is missing."
                )
                {
                    Origin = ZLinkErrorOrigin.Framework,
                }
            );
            return true;
        }

        try
        {
            if (
                string.Equals(
                    header.MessageName,
                    ZLinkRemoteActorJoinPackets.AdmissionPacketName,
                    StringComparison.Ordinal
                )
            )
            {
                var admissionRequest = ZLinkRemoteActorJoinPackets.DecodeAdmissionRequest(
                    received.Parts
                );
                var admissionReply = await runtime
                    .AdmitRoutedActorJoinAsync(
                        ZLinkSpotId.FromNativeRoutingId(nativeSpot.RoutingId),
                        admissionRequest,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var admissionReplyParts = ZLinkSpotReplyEnvelope.EncodeResponseParts(
                    channelName,
                    header.MessageName,
                    header.CorrelationId,
                    admissionReply,
                    typeof(ZLinkRemoteActorAdmissionReply)
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, admissionReplyParts);
                return true;
            }

            if (
                string.Equals(
                    header.MessageName,
                    ZLinkRemoteActorJoinPackets.AdmissionAbortPacketName,
                    StringComparison.Ordinal
                )
            )
            {
                var abortRequest = ZLinkRemoteActorJoinPackets.DecodeAdmissionAbortRequest(
                    received.Parts
                );
                await runtime
                    .AbortRoutedActorJoinAdmissionAsync(
                        ZLinkSpotId.FromNativeRoutingId(nativeSpot.RoutingId),
                        abortRequest,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var abortReplyParts = ZLinkSpotReplyEnvelope.EncodeResponseParts(
                    channelName,
                    header.MessageName,
                    header.CorrelationId,
                    abortRequest,
                    typeof(ZLinkRemoteActorAdmissionAbortRequest)
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, abortReplyParts);
                return true;
            }

            if (
                string.Equals(
                    header.MessageName,
                    ZLinkRemoteActorJoinPackets.HandoffCompletionPacketName,
                    StringComparison.Ordinal
                )
            )
            {
                var completionRequest = ZLinkRemoteActorJoinPackets.DecodeHandoffCompletionRequest(
                    received.Parts
                );
                await runtime
                    .CompleteRoutedActorHandoffAsync(
                        ZLinkSpotId.FromNativeRoutingId(nativeSpot.RoutingId),
                        completionRequest,
                        cancellationToken
                    )
                    .ConfigureAwait(false);
                var completionReplyParts = ZLinkSpotReplyEnvelope.EncodeResponseParts(
                    channelName,
                    header.MessageName,
                    header.CorrelationId,
                    completionRequest,
                    typeof(ZLinkRemoteActorHandoffCompletionRequest)
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, completionReplyParts);
                return true;
            }

            var joinRequest = ZLinkRemoteActorJoinPackets.DecodeJoinRequest(received.Parts);
            // The commit outlives a single RPC attempt: the joined callback
            // may hold longer than the request timeout, and the source's
            // deduped retry awaits the same preparation. Cancelling the
            // processing with the request would abort the in-flight join.
            var reply = await runtime
                .JoinRoutedActorAsync(
                    ZLinkSpotId.FromNativeRoutingId(nativeSpot.RoutingId),
                    joinRequest,
                    runtime.ShutdownToken
                )
                .ConfigureAwait(false);
            var replyParts = ZLinkRemoteActorJoinPackets.EncodeJoinReplyEnvelope(
                channelName,
                header.MessageName,
                header.CorrelationId,
                reply
            );
            ZLinkSpotReplySubmitter.SubmitAndDispose(received, replyParts);

            return true;
        }
        catch (Exception ex)
        {
            ReplyInternalRouteError(received, header, ex);
            return true;
        }
    }

    private void ReplyInternalRouteError(
        ZLinkBackendRouteReceived received,
        ZLinkEnvelopeHeader header,
        Exception exception
    )
    {
        // Internal route dispatcher failures are framework-generated
        // (zlink.origin marker): these packets never reach an application
        // handler.
        var replyParts = ZLinkSpotReplyEnvelope.EncodeErrorParts(
            channelName,
            header,
            exception,
            forceFrameworkOrigin: true
        );
        ZLinkSpotReplySubmitter.SubmitAndDispose(received, replyParts);
    }

    public async ValueTask DispatchSubscriptionsAsync(CancellationToken cancellationToken)
    {
        await subscriptions
            .DrainAsync(
                nativeSpot,
                runtime.Registration.Codecs,
                _dispatchErrors,
                _logger,
                InvokeSubscriptionAsync,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    // Runs one publish that relocation handed over instead of the mesh.
    internal ValueTask DispatchSubscriptionAsync(
        ZLinkBackendSubscribeMessage message,
        CancellationToken cancellationToken
    ) =>
        subscriptions.DispatchAsync(
            message,
            runtime.Registration.Codecs,
            _dispatchErrors,
            _logger,
            InvokeSubscriptionAsync,
            cancellationToken
        );

    public async ValueTask DiscardSubscriptionsAsync(CancellationToken cancellationToken)
    {
        await subscriptions
            .DrainAsync(
                nativeSpot,
                runtime.Registration.Codecs,
                _dispatchErrors,
                _logger,
                static (_, _, _, _) => ValueTask.CompletedTask,
                cancellationToken
            )
            .ConfigureAwait(false);
    }

    internal static bool IsInfrastructureRoute(ZLinkBackendRouteReceived received)
    {
        if (received.Parts.Count == 0)
            return false;
        try
        {
            var header = ZLinkEnvelopeCodec.DecodeHeader(received.Parts, validateFlow: false);
            return header.MessageName
                is ZLinkRemoteActorJoinPackets.RequestPacketName
                    or ZLinkRemoteActorJoinPackets.AdmissionPacketName
                    or ZLinkRemoteActorJoinPackets.AdmissionAbortPacketName
                    or ZLinkRemoteActorJoinPackets.CommitPacketName
                    or ZLinkRemoteActorJoinPackets.HandoffCompletionPacketName;
        }
        catch
        {
            return false;
        }
    }

    //  The rejection replies below decode the inbound envelope with the live
    //  spec 27 §4 capture gate: while tracing is on, a malformed flow pair is a
    //  protocol error (§3) and the operation completes as ProtocolError instead
    //  of the rejection kind; at Off the pair is framing only and is skipped.
    internal static void RejectApplicationRouteForDrain(
        ZLinkBackendRouteReceived received,
        string channelName,
        ZLinkAcceptedWorkAdmission admission,
        ZLinkFrameworkRuntime runtime,
        (string SpotId, string Source, Task Completion)? committedClose = null
    )
    {
        using (received)
        {
            if (!received.CanReply || received.Parts.Count == 0)
                return;
            try
            {
                var captureFlow = runtime.Flow.CaptureEnabled;
                var header = DecodeRejectionHeader(received, channelName, captureFlow);
                if (header is null)
                    return;

                var errorKind = admission.ErrorKind();
#pragma warning disable CS8524 // Only named admission results can reach the rejection path.
                var message = admission switch
                {
                    ZLinkAcceptedWorkAdmission.Accepted =>
                        "Accepted SPOT work reached the rejection path.",
                    ZLinkAcceptedWorkAdmission.Closed => "SPOT is closed.",
                    ZLinkAcceptedWorkAdmission.RelocationMoving => "SPOT is relocating.",
                    ZLinkAcceptedWorkAdmission.Closing => "SPOT is closing.",
                };
#pragma warning restore CS8524
                var reply = ZLinkSpotReplyEnvelope.EncodeErrorParts(
                    channelName,
                    header,
                    new ZLinkFrameworkException(errorKind, message)
                    {
                        Origin = ZLinkErrorOrigin.Framework,
                    }
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, reply);
                if (
                    captureFlow
                    && admission == ZLinkAcceptedWorkAdmission.Closing
                    && committedClose is { } close
                )
                {
                    using var flow = ZLinkFlowContext.Enter(
                        header.FlowId,
                        header.FlowOrigin,
                        captureFlow,
                        ZLinkFlowOrigin.Inbound
                    );
                    var flowValue = ZLinkFlowContext.Current;
                    var rejection = new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.SpotRoute,
                        ZLinkDispatchMessageKind.Request,
                        ZLinkDispatchErrorReason.StaleTarget,
                        ZLinkDispatchErrorAction.ReplyError,
                        header.MessageName,
                        channelName,
                        SpotId: close.SpotId,
                        CorrelationId: header.CorrelationId,
                        Exception: new ZLinkFrameworkException(
                            errorKind,
                            $"{message} Close reason: {ZLinkSpotCloseReason.ExplicitClose} via {close.Source}."
                        ),
                        ActivationState: "closing",
                        FlowId: flowValue?.FlowId,
                        FlowOrigin: flowValue?.Origin
                    );
                    runtime.Flow.TraceDispatchError(rejection);
                    _ = TraceCloseFailureAsync(runtime.Flow, close.Completion, rejection);
                }
            }
            catch (Exception exception)
            {
                ReportRejectionReplyFailure(runtime, exception);
            }
        }
    }

    private static async Task TraceCloseFailureAsync(
        ZLinkMessageFlowTracer flow,
        Task closeCompletion,
        ZLinkDispatchFailure rejection
    )
    {
        // The rejection has already completed on the wire. The existing Close
        // outcome can fail later, while the Spot is still waiting for started calls.
        await closeCompletion.ConfigureAwait(ConfigureAwaitOptions.SuppressThrowing);
        if (closeCompletion.Exception?.InnerException is { } failure && flow.CaptureEnabled)
            flow.TraceDispatchError(rejection with { Exception = failure.GetBaseException() });
    }

    internal static void RejectApplicationRouteForRelocation(
        ZLinkBackendRouteReceived received,
        string channelName,
        ZLinkFrameworkRuntime runtime
    )
    {
        using (received)
        {
            if (!received.CanReply || received.Parts.Count == 0)
                return;
            try
            {
                var header = DecodeRejectionHeader(
                    received,
                    channelName,
                    runtime.Flow.CaptureEnabled
                );
                if (header is null)
                    return;
                //  Relocation ingress refusal is framework-generated
                //  (zlink.origin marker on the error reply).
                var reply = ZLinkSpotReplyEnvelope.EncodeErrorParts(
                    channelName,
                    header,
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.Unavailable,
                        "SPOT relocation ingress hold is full or sealed.",
                        ZLinkRetryAdvice.RetryAfterBackoff
                    )
                    {
                        Origin = ZLinkErrorOrigin.Framework,
                    }
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, reply);
            }
            catch (Exception exception)
            {
                ReportRejectionReplyFailure(runtime, exception);
            }
        }
    }

    internal static void RejectApplicationRouteForStaleMessageFollow(
        ZLinkBackendRouteReceived received,
        string channelName,
        ZLinkFrameworkRuntime runtime
    )
    {
        using (received)
        {
            if (!received.CanReply || received.Parts.Count == 0)
                return;
            try
            {
                var header = DecodeRejectionHeader(
                    received,
                    channelName,
                    runtime.Flow.CaptureEnabled
                );
                if (header is null)
                    return;
                //  Stale route fence refusal is framework-generated
                //  (zlink.origin marker on the error reply).
                var reply = ZLinkSpotReplyEnvelope.EncodeErrorParts(
                    channelName,
                    header,
                    new ZLinkFrameworkException(
                        ZLinkFrameworkErrorKind.InvalidOperation,
                        "The Spot Message Follow route is stale."
                    )
                    {
                        Origin = ZLinkErrorOrigin.Framework,
                    }
                );
                ZLinkSpotReplySubmitter.SubmitAndDispose(received, reply);
            }
            catch (Exception exception)
            {
                ReportRejectionReplyFailure(runtime, exception);
            }
        }
    }

    private static void ReportRejectionReplyFailure(
        ZLinkFrameworkRuntime runtime,
        Exception exception
    ) =>
        runtime.ErrorSink.ReportRuntimeTaskException(
            nameof(ReportRejectionReplyFailure),
            exception
        );

    internal void RejectApplicationRouteForFailure(
        ZLinkBackendRouteReceived received,
        string channelName,
        Exception error,
        bool validateFlow
    )
    {
        using (received)
        {
            if (received.Parts.Count == 0)
                return;
            if (!received.CanReply && !_dispatchErrors.Enabled)
                return;
            var header = DecodeRejectionHeader(received, channelName, validateFlow);
            if (header is null)
                return;
            if (_dispatchErrors.Enabled)
            {
                var captured = ZLinkEnvelopeCodec.ValidFlow(header);
                using var flow = ZLinkFlowContext.Enter(
                    captured.FlowId,
                    captured.FlowOrigin,
                    _dispatchErrors.Flow.CaptureEnabled,
                    ZLinkFlowOrigin.Inbound,
                    createIfAbsent: false
                );
                _dispatchErrors.Report(
                    new ZLinkDispatchFailure(
                        ZLinkDispatchErrorSurface.InstanceSpot,
                        received.CanReply
                            ? ZLinkDispatchMessageKind.Request
                            : ZLinkDispatchMessageKind.Send,
                        ZLinkDispatchErrorReporter.ReasonFrom(error),
                        received.CanReply
                            ? ZLinkDispatchErrorAction.ReplyError
                            : ZLinkDispatchErrorAction.Drop,
                        header.MessageName,
                        channelName,
                        SpotId: received.SpotId,
                        CorrelationId: header.CorrelationId,
                        Exception: error
                    )
                );
            }
            if (!received.CanReply)
                return;
            ZLinkSpotReplySubmitter.SubmitAndDispose(
                received,
                ZLinkSpotReplyEnvelope.EncodeErrorParts(
                    channelName,
                    header,
                    error,
                    forceFrameworkOrigin: true
                )
            );
        }
    }

    //  Shared decode step for the rejection replies above. Returns null when the
    //  operation was already completed (as ProtocolError) or cannot be decoded.
    private static ZLinkEnvelopeHeader? DecodeRejectionHeader(
        ZLinkBackendRouteReceived received,
        string channelName,
        bool validateFlow
    )
    {
        try
        {
            return ZLinkEnvelopeCodec.DecodeHeader(received.Parts, validateFlow);
        }
        catch (ZLinkEnvelopeProtocolException protocolError)
        {
            if (ZLinkEnvelopeCodec.CanCorrelateReply(protocolError.Header))
                ZLinkSpotReplySubmitter.SubmitAndDispose(
                    received,
                    ZLinkSpotReplyEnvelope.EncodeProtocolErrorParts(
                        channelName,
                        protocolError.Header,
                        protocolError.Message
                    )
                );
            return null;
        }
    }

    private async ValueTask InvokeSubscriptionAsync(
        ZLinkSpotSubscriptionDescriptor descriptor,
        object? message,
        ZLinkPublishMessageContext context,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await handlerInvoker()
                .InvokeSubscriptionAsync(descriptor, message, context, cancellationToken)
                .ConfigureAwait(false);
        }
        catch (Exception ex)
        {
            var scope = new ZLinkDispatchFlowScope(
                ZLinkDispatchErrorSurface.SpotSubscription,
                _dispatchErrors.Flow.CaptureEnabled,
                ZLinkDispatchMessageKind.Publish,
                descriptor.MessageName,
                topic: descriptor.Topic
            );
            scope.HandlerException(_dispatchErrors, ZLinkDispatchErrorAction.Drop, ex);
        }
    }
}
