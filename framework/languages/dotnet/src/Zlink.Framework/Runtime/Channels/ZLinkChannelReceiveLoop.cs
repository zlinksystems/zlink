using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;
using Pb = Zlink.Framework.Runtime.Protocol.ServiceWireV1;

namespace Zlink.Framework.Runtime.Channels;

internal sealed class ZLinkChannelReceiveLoop(
    ZLinkFanoutPacketDispatcher dispatcher,
    ZLinkClientServerDispatcher clientServerDispatcher,
    TimeProvider? timeProvider = null
)
{
    // The bundle owns this logical source and closes its router after source removal.
    // Readiness and post-admission resume both enter the process receive role.
    public async ValueTask RunClientServerLoop(
        string channelName,
        IRouterSocket router,
        ZLinkClientServerServerIdentity identity,
        ZLinkApplicationJobQueue applicationJobQueue,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken
    )
    {
        await using var receivePoller = ZLinkBackendSocketPoller.Create(router);
        var receiveStoragePool = new ZLinkReceivedStoragePool();
        ZLinkChannelApplicationDispatchQueue<ClientServerDispatchWork> applicationDispatch = null!;
        ClientServerChannelDispatchContext dispatchContext = null!;
        applicationDispatch = new ZLinkChannelApplicationDispatchQueue<ClientServerDispatchWork>(
            $"client-server-application:{channelName}",
            errorSink,
            cancellationToken,
            forceStopToken,
            (work, token) => dispatchContext.DispatchAsync(work, token),
            work => dispatchContext.Reject(work),
            maximumConcurrentTurns: Execution.ZLinkProcessExecutionPool.ApplicationWorkerCount
        );
        dispatchContext = new ClientServerChannelDispatchContext(
            clientServerDispatcher,
            channelName,
            router,
            identity,
            receiveStoragePool,
            applicationDispatch.ReplyGate
        );
        try
        {
            var pendingBatch = new List<ClientServerDispatchWork>(
                ZLinkReceiveBatchBudget.MaximumRecords
            );
            var pendingLeases = new List<ZLinkApplicationJobQueueLease>(
                ZLinkReceiveBatchBudget.MaximumRecords
            );
            await identity.AttachRouterAsync(router).ConfigureAwait(false);
            try
            {
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Readiness belongs to the source lifetime. Only a received
                    // record enters the recoverable dispatch boundary below.
                    var nextLiveness = await identity
                        .TickLivenessAsync(router, receivePoller, cancellationToken)
                        .ConfigureAwait(false);
                    if (
                        !IsReadable(
                            await receivePoller
                                .WaitAsync(nextLiveness, cancellationToken)
                                .ConfigureAwait(false)
                        )
                    )
                        continue;
                    var reservation = default(ZLinkApplicationJobQueueReservation);
                    try
                    {
                        reservation = await applicationJobQueue
                            .AcquireBatchAsync(
                                ZLinkReceiveBatchBudget.MaximumRecords,
                                cancellationToken,
                                ZLinkApplicationJobOrigin.Remote
                            )
                            .ConfigureAwait(false);
                        var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
                        var receivedAt = (timeProvider ?? TimeProvider.System).GetUtcNow();
                        var flowCaptureEnabled = clientServerDispatcher.FlowCaptureEnabled;
                        var records = 0;
                        long bytes = 0;
                        var batchFlushed = false;
                        try
                        {
                            while (
                                reservation.Count != 0 && !cancellationToken.IsCancellationRequested
                            )
                            {
                                if (ZLinkReceiveBatchBudget.IsExhausted(records, bytes, startedAt))
                                    break;
                                await receivePoller.ResumeAsync().ConfigureAwait(false);
                                Received? received = null;
                                ZLinkApplicationJobQueueLease? admission = null;
                                try
                                {
                                    received = receiveStoragePool.Rent();
                                    if (!router.Recv(received, RecvFlags.DontWait))
                                        break;
                                    admission = reservation.Claim()!;
                                    records++;
                                    var isSinglePart = received.IsSinglePart;
                                    var firstPart = isSinglePart ? received.FirstPart() : null;
                                    bytes = checked(
                                        bytes
                                        + (
                                            isSinglePart
                                                ? Math.Max(firstPart!.Size, 0)
                                                : ZLinkReceiveBatchBudget.MeasureParts(
                                                    received.Parts
                                                )
                                        )
                                    );

                                    if (
                                        received.ReplyToken is null
                                        && isSinglePart
                                        && firstPart!.Size == 0
                                    )
                                        continue;
                                    if (received.RoutingId is not { } applicationSource)
                                        continue;
                                    var admitted = await identity
                                        .ObserveReceivedRecordAsync(
                                            applicationSource,
                                            received.RouteGeneration
                                        )
                                        .ConfigureAwait(false);
                                    var admittedMaximumMessageBytes = admitted.MaximumMessageBytes;
                                    var withinApplicationBound =
                                        admitted.Found
                                        && (
                                            isSinglePart
                                                ? ZLinkClientServerMessageBound.Fits(
                                                    firstPart!,
                                                    admittedMaximumMessageBytes
                                                )
                                                : ZLinkClientServerMessageBound.Fits(
                                                    received.Parts,
                                                    admittedMaximumMessageBytes
                                                )
                                        );
                                    if (isSinglePart && IsServiceRecord(firstPart!))
                                    {
                                        var validControl =
                                            ZLinkClientServerControlProtocol.TryDecodeRecord(
                                                received.Parts,
                                                out var control
                                            );
                                        if (validControl || control?.Hello is not null)
                                        {
                                            ReplyClientServerControl(
                                                router,
                                                received,
                                                validControl ? control : null,
                                                identity,
                                                errorSink,
                                                cancellationToken
                                            );
                                            continue;
                                        }
                                    }
                                    if (!admitted.Found)
                                        continue;
                                    if (!withinApplicationBound)
                                    {
                                        clientServerDispatcher.RejectMessageTooLarge(
                                            channelName,
                                            router,
                                            received,
                                            applicationDispatch.ReplyGate,
                                            admittedMaximumMessageBytes
                                        );
                                        continue;
                                    }
                                    (
                                        ZLinkEnvelopeHeader? Header,
                                        ZLinkEnvelopeProtocolException? Error,
                                        ZLinkMultipartPayloadView Payload
                                    )? envelope = null;
                                    if (flowCaptureEnabled)
                                    {
                                        var traced = clientServerDispatcher.ReadHeader(received);
                                        if (traced.Header is not null)
                                            clientServerDispatcher.TraceReceived(
                                                traced.Header,
                                                channelName
                                            );
                                        envelope = traced;
                                    }
                                    pendingBatch.Add(
                                        new ClientServerDispatchWork(
                                            received,
                                            admittedMaximumMessageBytes,
                                            admission,
                                            envelope,
                                            receivedAt
                                        )
                                    );
                                    pendingLeases.Add(admission);
                                    // Ownership moved to pendingBatch; flush submits it after
                                    // MarkQueuedBatch runs, or finally rejects any unsubmitted entry.
                                    received = null;
                                    admission = null;
                                }
                                catch (Exception) when (cancellationToken.IsCancellationRequested)
                                {
                                    throw;
                                }
                                catch (ObjectDisposedException)
                                {
                                    return;
                                }
                                catch (Exception exception)
                                {
                                    errorSink.ReportRuntimeTaskException(
                                        $"client-server-dispatch:{channelName}",
                                        exception
                                    );
                                    break;
                                }
                                finally
                                {
                                    if (received is { } storage)
                                        receiveStoragePool.Return(storage);
                                    admission?.Dispose();
                                }
                            }
                            batchFlushed = true;
                            try
                            {
                                FlushClientServerBatch(
                                    applicationJobQueue,
                                    applicationDispatch,
                                    dispatchContext,
                                    channelName,
                                    flowCaptureEnabled,
                                    pendingBatch,
                                    pendingLeases,
                                    cancellationToken
                                );
                            }
                            catch (Exception) when (cancellationToken.IsCancellationRequested)
                            {
                                throw;
                            }
                            catch (ObjectDisposedException)
                            {
                                return;
                            }
                            catch (Exception exception)
                            {
                                errorSink.ReportRuntimeTaskException(
                                    $"client-server-dispatch:{channelName}",
                                    exception
                                );
                            }
                        }
                        finally
                        {
                            if (!batchFlushed)
                                RejectPendingClientServerBatch(pendingBatch, dispatchContext);
                            pendingBatch.Clear();
                            pendingLeases.Clear();
                        }
                    }
                    finally
                    {
                        reservation.Dispose();
                    }
                }
            }
            catch (Exception) when (cancellationToken.IsCancellationRequested) { }
            finally
            {
                await identity.DetachRouterAsync(router).ConfigureAwait(false);
            }
        }
        finally
        {
            // Accepted handlers and their replies finish before the router closes
            // (client-server channel section 6, step 4).
            await applicationDispatch.DisposeAsync().ConfigureAwait(false);
        }
    }

    private void FlushClientServerBatch(
        ZLinkApplicationJobQueue applicationJobQueue,
        ZLinkChannelApplicationDispatchQueue<ClientServerDispatchWork> applicationDispatch,
        ClientServerChannelDispatchContext dispatchContext,
        string channelName,
        bool flowCaptureEnabled,
        List<ClientServerDispatchWork> pendingBatch,
        List<ZLinkApplicationJobQueueLease> pendingLeases,
        CancellationToken cancellationToken
    )
    {
        if (pendingBatch.Count == 0)
            return;
        var nextIndex = 0;
        var enqueued = 0;
        try
        {
            if (cancellationToken.IsCancellationRequested)
                return;
            // Transition all reserved permits in this batch to queued before any item is
            // visible to workers or signaled.
            applicationJobQueue.MarkQueuedBatch(pendingLeases);
            if (flowCaptureEnabled)
            {
                for (var index = 0; index < pendingBatch.Count; index++)
                {
                    if (pendingBatch[index].Envelope?.Header is { } header)
                        clientServerDispatcher.TraceAdmitted(header, channelName);
                }
            }
            while (nextIndex < pendingBatch.Count)
            {
                var work = pendingBatch[nextIndex++];
                if (applicationDispatch.TryEnqueue(work, cancellationToken, deferSignal: true))
                    enqueued++;
            }
        }
        finally
        {
            for (; nextIndex < pendingBatch.Count; nextIndex++)
                dispatchContext.Reject(pendingBatch[nextIndex]);
            if (enqueued > 0)
                applicationDispatch.FlushSignals(enqueued);
        }
    }

    private static void RejectPendingClientServerBatch(
        List<ClientServerDispatchWork> pendingBatch,
        ClientServerChannelDispatchContext dispatchContext
    )
    {
        for (var index = 0; index < pendingBatch.Count; index++)
            dispatchContext.Reject(pendingBatch[index]);
    }

    private sealed class ClientServerChannelDispatchContext(
        ZLinkClientServerDispatcher dispatcher,
        string channelName,
        IRouterSocket router,
        ZLinkClientServerServerIdentity identity,
        ZLinkReceivedStoragePool receiveStoragePool,
        ZLinkChannelReplyGate replyGate
    )
    {
        internal void Reject(ClientServerDispatchWork work)
        {
            try
            {
                receiveStoragePool.Return(work.Received);
            }
            finally
            {
                work.Admission.Dispose();
            }
        }

        internal async ValueTask DispatchAsync(
            ClientServerDispatchWork work,
            CancellationToken cancellationToken
        )
        {
            try
            {
                using var invocation = ZLinkApplicationJobQueueInvocation.Enter(work.Admission);
                await dispatcher
                    .DispatchAsync(
                        channelName,
                        router,
                        work.Received,
                        replyGate,
                        work.MaximumMessageBytes,
                        cancellationToken,
                        work.Envelope,
                        work.ReceivedAt,
                        identity
                    )
                    .ConfigureAwait(false);
            }
            finally
            {
                receiveStoragePool.Return(work.Received);
            }
        }
    }

    internal static void ReplyClientServerControl(
        IRouterSocket router,
        Received received,
        Pb.ServiceRecord? control,
        ZLinkClientServerServerIdentity identity,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken cancellationToken
    )
    {
        if (received.RoutingId is not { } sourceRid)
            return;
        if (control?.LivenessAck is { } livenessAck)
        {
            AwaitStateLane(
                identity.AcceptLivenessAckAsync(
                    sourceRid,
                    received.RouteGeneration,
                    livenessAck.ProbeId
                )
            );
            return;
        }
        if (control?.LivenessProbe is { } probe)
        {
            identity.RecordLivenessProbe(sourceRid);
            var ack = ZLinkClientServerControlProtocol.EncodeLivenessAck(probe.ProbeId);
            if (received.ReplyToken is not null)
                ReplyOwned(router, sourceRid, received.ReplyToken, ack);
            else
                ZLinkUnawaitedSubmit.Observe(
                    SendOwnedAsync(router, sourceRid, ack, cancellationToken),
                    nameof(ReplyClientServerControl),
                    errorSink
                );
            return;
        }
        var snapshot = AwaitStateLane(identity.ReadAsync());
        var hello = ZLinkClientServerControlProtocol.ReadHello(control);
        var accepted =
            hello is not null
            && StringComparer.Ordinal.Equals(hello.ChannelName, identity.ChannelName.Value)
            && ZLinkClientServerControlProtocol.SecurityIdentityMatches(
                identity.SecurityIdentity,
                hello.SecurityIdentity
            );
        var negotiatedMaximumMessageBytes = accepted
            ? Math.Min(
                hello!.NormalizedEffectiveMaxMessageBytes,
                identity.NormalizedEffectiveMaxMessageBytes
            )
            : 0;
        var reply = accepted
            ? ZLinkClientServerControlProtocol.EncodeAdmission(
                identity.ToAdmission(snapshot) with
                {
                    NormalizedEffectiveMaxMessageBytes = negotiatedMaximumMessageBytes,
                }
            )
            : ZLinkClientServerControlProtocol.EncodeReject(
                Pb.RejectReason.ProtocolVersionUnsupported
            );
        if (ReplyOwned(router, sourceRid, received.ReplyToken, reply) && accepted)
            AwaitStateLane(
                identity.AdmitPeerAsync(
                    sourceRid,
                    negotiatedMaximumMessageBytes,
                    received.RouteGeneration
                )
            );
    }

    private static bool ReplyOwned(
        IRouterSocket router,
        RoutingId sourceRid,
        ReplyToken? replyToken,
        Message reply
    )
    {
        try
        {
            if (replyToken is not { } value)
                return false;
            router.Reply(sourceRid, value).Message(reply).Submit();
            return true;
        }
        finally
        {
            reply.Dispose();
        }
    }

    private static async ValueTask SendOwnedAsync(
        IRouterSocket router,
        RoutingId sourceRid,
        Message message,
        CancellationToken cancellationToken
    )
    {
        try
        {
            await router
                .Send(sourceRid)
                .Message(message)
                .Async(cancellationToken)
                .EnsureAcceptedAsync()
                .ConfigureAwait(false);
        }
        finally
        {
            message.Dispose();
        }
    }

    // The subscriber bundle closes its SUB after this logical source ends.
    public async ValueTask RunSubscriberLoop(
        string channelName,
        ISubSocket subscriber,
        ZLinkApplicationJobQueue applicationJobQueue,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken
    )
    {
        var applicationDispatch = new ZLinkChannelApplicationDispatchQueue<FanoutDispatchWork>(
            $"fanout-application:{channelName}",
            errorSink,
            cancellationToken,
            forceStopToken,
            DispatchFanoutAsync,
            RejectFanoutDispatch
        );
        try
        {
            await RunFanoutReceive(
                    channelName,
                    subscriber,
                    onActivity: null,
                    onProtocolError: () =>
                        // A reserved topic carrying anything else is a protocol error. Leaving
                        // the loop closes this publisher's socket, which is the only connection
                        // it governs.
                        errorSink.ReportRuntimeTaskException(
                            $"channel-subscriber:{channelName}",
                            new InvalidOperationException(
                                "Fanout publisher sent a malformed liveness beacon."
                            )
                        ),
                    applicationJobQueue,
                    applicationDispatch,
                    cancellationToken
                )
                .ConfigureAwait(false);
        }
        finally
        {
            await applicationDispatch.DisposeAsync().ConfigureAwait(false);
        }
    }

    // The automatic connection closes its SUB after this logical source ends.
    public ValueTask RunFanoutConnectionLoop(
        string channelName,
        ISubSocket subscriber,
        Action onActivity,
        Action onProtocolError,
        ZLinkApplicationJobQueue applicationJobQueue,
        ZLinkChannelApplicationDispatchQueue<FanoutDispatchWork> applicationDispatch,
        CancellationToken cancellationToken
    ) =>
        RunFanoutReceive(
            channelName,
            subscriber,
            onActivity,
            onProtocolError,
            applicationJobQueue,
            applicationDispatch,
            cancellationToken
        );

    private async ValueTask RunFanoutReceive(
        string channelName,
        ISubSocket subscriber,
        Action? onActivity,
        Action onProtocolError,
        ZLinkApplicationJobQueue applicationJobQueue,
        ZLinkChannelApplicationDispatchQueue<FanoutDispatchWork> applicationDispatch,
        CancellationToken cancellationToken
    )
    {
        await using var receivePoller = ZLinkBackendSocketPoller.Create(subscriber);
        var topicMessagePool = new ZLinkTopicMessageStoragePool();
        TopicMessage? topicMessage = topicMessagePool.Rent();
        try
        {
            while (!cancellationToken.IsCancellationRequested)
            {
                var reservation = default(ZLinkApplicationJobQueueReservation);
                try
                {
                    if (
                        !IsReadable(
                            await receivePoller
                                .WaitAsync(Timeout.InfiniteTimeSpan, cancellationToken)
                                .ConfigureAwait(false)
                        )
                    )
                        continue;
                    reservation = await applicationJobQueue
                        .AcquireBatchAsync(
                            ZLinkReceiveBatchBudget.MaximumRecords,
                            cancellationToken,
                            ZLinkApplicationJobOrigin.Remote
                        )
                        .ConfigureAwait(false);
                    await receivePoller.ResumeAsync().ConfigureAwait(false);
                    var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
                    long bytes = 0;
                    for (
                        var count = 0;
                        reservation.Count != 0 && !cancellationToken.IsCancellationRequested;
                        count++
                    )
                    {
                        if (ZLinkReceiveBatchBudget.IsExhausted(count, bytes, startedAt))
                            break;
                        await receivePoller.ResumeAsync().ConfigureAwait(false);
                        ZLinkApplicationJobQueueLease? admission = null;
                        try
                        {
                            if (!subscriber.Subscribe(topicMessage!, RecvFlags.DontWait))
                                break;
                            admission = reservation.Claim()!;
                            bytes = checked(
                                bytes + ZLinkReceiveBatchBudget.MeasureParts(topicMessage!.Parts)
                            );
                            // Beacons share the PUB socket but never enter application queues.
                            if (ZLinkFanoutLivenessProtocol.IsReservedTopic(topicMessage.Topic))
                            {
                                if (!ZLinkFanoutLivenessProtocol.IsValidBeacon(topicMessage))
                                {
                                    onProtocolError();
                                    return;
                                }
                                onActivity?.Invoke();
                                topicMessagePool.Return(topicMessage);
                                topicMessage = null;
                                topicMessage = topicMessagePool.Rent();
                                continue;
                            }
                            onActivity?.Invoke();
                            var envelope = dispatcher.ReadHeader(topicMessage.Parts);
                            if (envelope.Header is not null)
                                admission.MarkQueued();
                            _ = applicationDispatch.TryEnqueue(
                                new FanoutDispatchWork(
                                    channelName,
                                    topicMessage,
                                    topicMessagePool,
                                    admission,
                                    envelope
                                ),
                                cancellationToken
                            );
                            topicMessage = null;
                            admission = null;
                            topicMessage = topicMessagePool.Rent();
                        }
                        finally
                        {
                            admission?.Dispose();
                        }
                    }
                }
                catch (Exception) when (cancellationToken.IsCancellationRequested)
                {
                    break;
                }
                catch (ObjectDisposedException)
                {
                    break;
                }
                finally
                {
                    reservation.Dispose();
                }
            }
        }
        finally
        {
            if (topicMessage is { } storage)
                topicMessagePool.Return(storage);
        }
    }

    private static void RejectFanoutDispatch(FanoutDispatchWork work)
    {
        work.TopicMessagePool.Return(work.TopicMessage);
        work.Admission.Dispose();
    }

    private async ValueTask DispatchFanoutAsync(
        FanoutDispatchWork work,
        CancellationToken cancellationToken
    )
    {
        try
        {
            using var invocation = ZLinkApplicationJobQueueInvocation.Enter(work.Admission);
            await dispatcher
                .DispatchEventMessageAsync(
                    work.ChannelName,
                    work.TopicMessage,
                    cancellationToken,
                    work.Envelope
                )
                .ConfigureAwait(false);
        }
        finally
        {
            work.TopicMessagePool.Return(work.TopicMessage);
        }
    }

    private static bool IsServiceRecord(Message part)
    {
        var span = part.AsReadOnlySpan();
        return span.Length >= ZLinkRecordCodec.PrefixSize
            && span[0] == (byte)ZLinkRecordKind.Service;
    }

    private static bool IsReadable(ZLinkBackendSocketReadiness readiness) =>
        (
            readiness
            & (
                ZLinkBackendSocketReadiness.Readable
                | ZLinkBackendSocketReadiness.Error
                | ZLinkBackendSocketReadiness.Priority
            )
        ) != 0;

    private readonly record struct ClientServerDispatchWork(
        Received Received,
        uint MaximumMessageBytes,
        ZLinkApplicationJobQueueLease Admission,
        (
            ZLinkEnvelopeHeader? Header,
            ZLinkEnvelopeProtocolException? Error,
            ZLinkMultipartPayloadView Payload
        )? Envelope,
        DateTimeOffset ReceivedAt
    );

    internal ZLinkChannelApplicationDispatchQueue<FanoutDispatchWork> CreateFanoutDispatchQueue(
        string channelName,
        IZLinkRuntimeFailureReporter errorSink,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken
    ) =>
        new(
            $"fanout-application:{channelName}",
            errorSink,
            cancellationToken,
            forceStopToken,
            DispatchFanoutAsync,
            RejectFanoutDispatch
        );

    internal readonly record struct FanoutDispatchWork(
        string ChannelName,
        TopicMessage TopicMessage,
        ZLinkTopicMessageStoragePool TopicMessagePool,
        ZLinkApplicationJobQueueLease Admission,
        (ZLinkEnvelopeHeader? Header, ZLinkEnvelopeProtocolException? Error) Envelope
    );
}
