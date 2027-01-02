using System.Collections.Concurrent;
using Zlink.Framework.Runtime.Backend.DotNet.Wrappers;
using Zlink.Framework.Runtime.Execution;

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
        ZLinkChannelReplyGate replyGate,
        CancellationToken cancellationToken,
        CancellationToken forceStopToken
    )
    {
        await using var monitor = router.MonitorOpen(
            SocketEvent.ConnectionReady | SocketEvent.Disconnected
        );
        await using var receivePoller = new ClientServerReceivePoller(router, monitor);
        var peerAddresses = new ConcurrentDictionary<RoutingId, PeerAddressEntry>();
        var clock = timeProvider ?? TimeProvider.System;
        var replies = clientServerDispatcher.Replies(
            replyGate,
            channelName,
            router,
            identity.ServerRidHex,
            applicationJobQueue
        );
        replies.Attach(
            receivePoller.Wake,
            exception =>
                errorSink.ReportRuntimeTaskException(
                    $"client-server-reply:{channelName}",
                    exception
                )
        );
        var waitingReplies = new ClientServerWaitingReplies(
            replies,
            receivePoller,
            monitor,
            peerAddresses,
            errorSink,
            channelName
        );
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
            maximumConcurrentTurns: Execution.ZLinkProcessExecutionPool.ApplicationWorkerCount,
            replyGate: replyGate,
            sharedInvocationOrigin: clientServerDispatcher.HasFilters
                ? null
                : ZLinkApplicationJobOrigin.Remote
        );
        dispatchContext = new ClientServerChannelDispatchContext(
            clientServerDispatcher,
            channelName,
            router,
            identity,
            peerAddresses,
            receiveStoragePool,
            replyGate,
            () => applicationDispatch.IsStopped || cancellationToken.IsCancellationRequested
        );
        try
        {
            var pendingBatch = new List<ClientServerDispatchWork>(
                ZLinkReceiveBatchBudget.MaximumRecords
            );
            await identity.AttachRouterAsync(router).ConfigureAwait(false);
            try
            {
                DrainServerMonitor(monitor, peerAddresses);
                while (!cancellationToken.IsCancellationRequested)
                {
                    // Readiness belongs to the source lifetime. Only a received
                    // record enters the recoverable dispatch boundary below.
                    waitingReplies.Watch(readable: true);
                    var (routerReady, routerWritable, monitorReady, timedOut) = await receivePoller
                        .WaitPairAsync(waitingReplies.Delay, cancellationToken)
                        .ConfigureAwait(false);
                    // Drain monitor events before reading application messages so
                    // newly connected peers already have their address recorded.
                    if (monitorReady || routerReady)
                        DrainServerMonitor(monitor, peerAddresses);
                    // The waiting replies leave before the next records are received.
                    waitingReplies.Send(routerWritable || timedOut);
                    if (!routerReady)
                        continue;
                    var reservation = default(ZLinkApplicationJobQueueReservation);
                    try
                    {
                        var acquiring = applicationJobQueue.AcquireBatchAsync(
                            ZLinkReceiveBatchBudget.MaximumRecords,
                            cancellationToken,
                            ZLinkApplicationJobOrigin.Remote
                        );
                        if (acquiring.IsCompleted)
                            reservation = acquiring.Result;
                        else
                        {
                            var acquired = acquiring.AsTask();
                            try
                            {
                                await waitingReplies
                                    .UntilAsync(acquired, cancellationToken)
                                    .ConfigureAwait(false);
                            }
                            catch
                            {
                                // A reservation that still arrives gives its permits back.
                                _ = acquired.ContinueWith(
                                    static done => done.Result.Dispose(),
                                    CancellationToken.None,
                                    TaskContinuationOptions.OnlyOnRanToCompletion
                                        | TaskContinuationOptions.ExecuteSynchronously,
                                    TaskScheduler.Default
                                );
                                throw;
                            }
                            reservation = await acquired.ConfigureAwait(false);
                        }
                        await receivePoller.ResumeAsync().ConfigureAwait(false);
                        var startedAt = System.Diagnostics.Stopwatch.GetTimestamp();
                        var receivedAt = clock.GetUtcNow();
                        var receivedTimestamp = clock.GetTimestamp();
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
                                Received? received = null;
                                ZLinkApplicationJobQueueLease? admission = null;
                                var acceptedWork = false;
                                try
                                {
                                    received = receiveStoragePool.Rent();
                                    if (!router.Recv(received, RecvFlags.DontWait))
                                        break;
                                    var isSinglePart = received.IsSinglePart;
                                    var firstPart = isSinglePart ? received.FirstPart() : null;
                                    var recordBytes = isSinglePart
                                        ? Math.Max(firstPart!.Size, 0)
                                        : ZLinkReceiveBatchBudget.MeasureParts(received.Parts);
                                    admission = reservation.Claim(recordBytes)!;
                                    records++;
                                    bytes = checked(bytes + recordBytes);

                                    if (
                                        received.ReplyToken is null
                                        && isSinglePart
                                        && firstPart!.Size == 0
                                    )
                                        continue;
                                    if (received.RoutingId is null)
                                        continue;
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
                                                channelName,
                                                identity.ServerRidHex
                                            );
                                        envelope = traced;
                                    }
                                    // Spec 03 §6: judge drain/fencing admission once at receive
                                    // time so work already queued before drain finishes and is
                                    // counted by WaitForAcceptedWorkAsync, with zero extra locks
                                    // or allocations.
                                    acceptedWork = identity.TryBeginAcceptedWork();
                                    pendingBatch.Add(
                                        new ClientServerDispatchWork(
                                            received,
                                            admission,
                                            envelope,
                                            receivedAt,
                                            acceptedWork,
                                            receivedTimestamp
                                        )
                                    );
                                    // Ownership moved to pendingBatch; flush submits it after
                                    // MarkQueuedBatch runs, or finally rejects any unsubmitted entry.
                                    received = null;
                                    admission = null;
                                    acceptedWork = false;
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
                                    if (acceptedWork)
                                        identity.EndAcceptedWork();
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
                                    identity.ServerRidHex,
                                    flowCaptureEnabled,
                                    pendingBatch,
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
            // Accepted handlers finish and the waiting replies leave until the reply deadline;
            // the router closes after them (client-server channel section 6, step 4).
            var stopped = applicationDispatch.DisposeAsync().AsTask();
            try
            {
                try
                {
                    await waitingReplies
                        .UntilAsync(stopped, CancellationToken.None)
                        .ConfigureAwait(false);
                    await waitingReplies.UntilEmptyAsync(replyGate).ConfigureAwait(false);
                }
                catch (ObjectDisposedException)
                {
                    // The receive role has ended, so nothing sends a waiting reply again.
                }
                await stopped.ConfigureAwait(false);
            }
            finally
            {
                replies.Close();
            }
        }
    }

    private void FlushClientServerBatch(
        ZLinkApplicationJobQueue applicationJobQueue,
        ZLinkChannelApplicationDispatchQueue<ClientServerDispatchWork> applicationDispatch,
        ClientServerChannelDispatchContext dispatchContext,
        string channelName,
        string serverRidHex,
        bool flowCaptureEnabled,
        List<ClientServerDispatchWork> pendingBatch,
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
            applicationJobQueue.MarkQueuedBatch(pendingBatch, static work => work.Admission);
            if (flowCaptureEnabled)
            {
                for (var index = 0; index < pendingBatch.Count; index++)
                {
                    if (pendingBatch[index].Envelope?.Header is { } header)
                        clientServerDispatcher.TraceAdmitted(header, channelName, serverRidHex);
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

    internal readonly record struct PeerAddressEntry(string Address, ulong ConnectionId);

    internal static void DrainServerMonitor(
        ISocketMonitor monitor,
        ConcurrentDictionary<RoutingId, PeerAddressEntry> peerAddresses
    )
    {
        while (monitor.Recv(RecvFlags.DontWait) is { } evt)
            ApplyServerMonitorEvent(evt, peerAddresses);
    }

    internal static void ApplyServerMonitorEvent(
        MonitorEvent evt,
        ConcurrentDictionary<RoutingId, PeerAddressEntry> peerAddresses
    )
    {
        if (evt.RoutingId is not { Size: > 0 } rid)
            return;
        if (
            evt.Event == MonitorEventType.ConnectionReady
            && (evt.Flags & MonitorEventFlags.ConnectionReadyEdge) != 0
        )
        {
            if (!string.IsNullOrEmpty(evt.RemoteAddr))
                peerAddresses[rid] = new PeerAddressEntry(evt.RemoteAddr, evt.ConnectionId);
        }
        else if (evt.Event == MonitorEventType.Disconnected)
        {
            if (
                peerAddresses.TryGetValue(rid, out var current)
                && current.ConnectionId == evt.ConnectionId
            )
                peerAddresses.TryRemove(rid, out _);
        }
    }

    // Sends the replies that wait for room again, on the receive source of their ROUTER
    // (client-server channel section 5.4). The receive loop is its only caller.
    private sealed class ClientServerWaitingReplies(
        ZLinkClientServerReplyQueue replies,
        ClientServerReceivePoller receivePoller,
        ISocketMonitor monitor,
        ConcurrentDictionary<RoutingId, PeerAddressEntry> peerAddresses,
        IZLinkRuntimeFailureReporter errorSink,
        string channelName
    )
    {
        internal TimeSpan Delay => replies.RetryDelay;

        internal void Watch(bool readable) => receivePoller.Watch(readable, replies.WantsWritable);

        internal void Send(bool writableReady)
        {
            try
            {
                replies.RetryIfDue(writableReady);
            }
            catch (Exception exception)
            {
                errorSink.ReportRuntimeTaskException(
                    $"client-server-dispatch:{channelName}",
                    exception
                );
            }
        }

        // Receiving is stopped until the task ends, and the waiting replies keep leaving.
        internal async ValueTask UntilAsync(Task pending, CancellationToken cancellationToken)
        {
            if (pending.IsCompleted)
                return;
            _ = pending.ContinueWith(
                static (_, poller) => ((ClientServerReceivePoller)poller!).Wake(),
                receivePoller,
                CancellationToken.None,
                TaskContinuationOptions.ExecuteSynchronously,
                TaskScheduler.Default
            );
            while (!pending.IsCompleted)
                await TurnAsync(Delay, cancellationToken).ConfigureAwait(false);
        }

        // Until no reply waits or the time for replies has passed.
        internal async ValueTask UntilEmptyAsync(ZLinkChannelReplyGate replyGate)
        {
            while (
                replies.HasWaiting
                && replyGate.Remaining is { } remaining
                && remaining > TimeSpan.Zero
            )
            {
                var delay = Delay;
                await TurnAsync(remaining < delay ? remaining : delay, CancellationToken.None)
                    .ConfigureAwait(false);
            }
        }

        private async ValueTask TurnAsync(TimeSpan delay, CancellationToken cancellationToken)
        {
            Watch(readable: false);
            var (_, routerWritable, monitorReady, timedOut) = await receivePoller
                .WaitPairAsync(delay, cancellationToken)
                .ConfigureAwait(false);
            if (monitorReady)
                DrainServerMonitor(monitor, peerAddresses);
            Send(routerWritable || timedOut);
        }
    }

    private sealed class ClientServerReceivePoller : IZLinkBackendSocketPoller
    {
        private const nuint RouterSlot = 1;
        private const nuint MonitorSlot = 2;
        private readonly ZLinkProcessExecutionPool.ReceiveSource _source;
        private readonly ZLinkProcessExecutionPool.ReceiveEvent[] _events =
            new ZLinkProcessExecutionPool.ReceiveEvent[2];
        private readonly IRouterSocket _router;
        private PollEventFlags _routerEvents =
            PollEventFlags.PollIn | PollEventFlags.PollCompletion;

        internal ClientServerReceivePoller(IRouterSocket router, ISocketMonitor monitor)
        {
            _router = router;
            _source = ZLinkProcessExecutionPool.CreateReceiveSource();
            _source.Add(router, _routerEvents, RouterSlot);
            _source.Add(monitor, PollEventFlags.PollIn, MonitorSlot);
        }

        // A ROUTER is writable most of the time, so that signal is asked for only while a
        // reply waits; records are not asked for while receiving is stopped.
        internal void Watch(bool readable, bool writable)
        {
            var events = PollEventFlags.PollCompletion;
            if (readable)
                events |= PollEventFlags.PollIn;
            if (writable)
                events |= PollEventFlags.PollOut;
            if (events == _routerEvents)
                return;
            _routerEvents = events;
            _source.Modify(_router, events);
        }

        internal async ValueTask<(
            bool RouterReady,
            bool RouterWritable,
            bool MonitorReady,
            bool TimedOut
        )> WaitPairAsync(TimeSpan timeout, CancellationToken cancellationToken)
        {
            _source.SetCancellationToken(cancellationToken);
            var count = await _source.WaitAsync(_events, timeout).ConfigureAwait(false);
            var routerReady = false;
            var routerWritable = false;
            var monitorReady = false;
            for (var index = 0; index < count; index++)
            {
                var item = _events[index];
                if (item.Slot == RouterSlot)
                {
                    if ((item.Revents & PollEventFlags.PollIn) != 0)
                        routerReady = true;
                    if ((item.Revents & PollEventFlags.PollOut) != 0)
                        routerWritable = true;
                }
                else if (item.Slot == MonitorSlot && (item.Revents & PollEventFlags.PollIn) != 0)
                    monitorReady = true;
            }
            return (routerReady, routerWritable, monitorReady, count == 0);
        }

        public async ValueTask<ZLinkBackendSocketReadiness> WaitAsync(
            TimeSpan timeout,
            CancellationToken cancellationToken
        )
        {
            var (routerReady, _, _, _) = await WaitPairAsync(timeout, cancellationToken)
                .ConfigureAwait(false);
            return routerReady
                ? ZLinkBackendSocketReadiness.Readable
                : ZLinkBackendSocketReadiness.None;
        }

        public void Wake() => _source.Wake();

        public ValueTask WaitForWakeAsync(CancellationToken cancellationToken) =>
            _source.WaitForWakeAsync(cancellationToken);

        public ValueTask ResumeAsync() => _source.ResumeAsync();

        public ValueTask DisposeAsync() => _source.DisposeAsync();
    }

    internal sealed class ClientServerChannelDispatchContext(
        ZLinkClientServerDispatcher dispatcher,
        string channelName,
        IRouterSocket router,
        ZLinkClientServerServerIdentity identity,
        ConcurrentDictionary<RoutingId, PeerAddressEntry> peerAddresses,
        ZLinkReceivedStoragePool receiveStoragePool,
        ZLinkChannelReplyGate replyGate,
        Func<bool> isQueueClosed
    )
    {
        private readonly Func<RoutingId, string?> _resolvePeerAddress = rid =>
            peerAddresses.TryGetValue(rid, out var entry) ? entry.Address : null;

        internal void Reject(ClientServerDispatchWork work)
        {
            try
            {
                if (isQueueClosed())
                {
                    // A rejected work item never entered the invocation scope that normally
                    // returns admission at reply submission. Return its captured lease first.
                    work.Admission.Dispose();
                    try
                    {
                        dispatcher.RejectQueueClosed(
                            channelName,
                            router,
                            work.Received,
                            replyGate,
                            work.Envelope,
                            identity.ServerRidHex,
                            receivedAt: work.ReceivedAt,
                            receivedTimestamp: work.ReceivedTimestamp
                        );
                    }
                    catch
                    {
                        // Router or reply gate may already be closing during shutdown.
                    }
                }
                receiveStoragePool.Return(work.Received);
            }
            finally
            {
                try
                {
                    if (work.Accepted)
                        identity.EndAcceptedWork();
                }
                finally
                {
                    work.Admission.Dispose();
                }
            }
        }

        internal async ValueTask DispatchAsync(
            ClientServerDispatchWork work,
            CancellationToken cancellationToken
        )
        {
            try
            {
                if (dispatcher.HasFilters)
                {
                    using var invocation = ZLinkApplicationJobQueueInvocation.Enter(work.Admission);
                    await dispatcher
                        .DispatchAsync(
                            channelName,
                            router,
                            work.Received,
                            replyGate,
                            cancellationToken,
                            work.Envelope,
                            work.ReceivedAt,
                            identity,
                            _resolvePeerAddress,
                            acceptedAtReceive: work.Accepted,
                            receivedTimestamp: work.ReceivedTimestamp
                        )
                        .ConfigureAwait(false);
                }
                else
                {
                    using var fallbackTurn = ZLinkApplicationJobQueueInvocation.IsActive
                        ? default
                        : ZLinkApplicationJobQueueInvocation.EnterActiveTurn(work.Admission.Origin);
                    try
                    {
                        await dispatcher
                            .DispatchAsync(
                                channelName,
                                router,
                                work.Received,
                                replyGate,
                                cancellationToken,
                                work.Envelope,
                                work.ReceivedAt,
                                identity,
                                _resolvePeerAddress,
                                acceptedAtReceive: work.Accepted,
                                receivedTimestamp: work.ReceivedTimestamp,
                                admission: work.Admission
                            )
                            .ConfigureAwait(false);
                    }
                    finally
                    {
                        work.Admission.Dispose();
                    }
                }
            }
            finally
            {
                try
                {
                    receiveStoragePool.Return(work.Received);
                }
                finally
                {
                    if (work.Accepted)
                        identity.EndAcceptedWork();
                }
            }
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
                    receiveClock: null,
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
        ZLinkReceiveClock receiveClock,
        Action onActivity,
        Action onProtocolError,
        ZLinkApplicationJobQueue applicationJobQueue,
        ZLinkChannelApplicationDispatchQueue<FanoutDispatchWork> applicationDispatch,
        CancellationToken cancellationToken
    ) =>
        RunFanoutReceive(
            channelName,
            subscriber,
            receiveClock,
            onActivity,
            onProtocolError,
            applicationJobQueue,
            applicationDispatch,
            cancellationToken
        );

    private async ValueTask RunFanoutReceive(
        string channelName,
        ISubSocket subscriber,
        ZLinkReceiveClock? receiveClock,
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
                    reservation = new(
                        applicationJobQueue,
                        ZLinkApplicationJobOrigin.RemoteWithoutPause,
                        0
                    );
                    reservation.ReserveAvailable(ZLinkReceiveBatchBudget.MaximumRecords);
                    if (reservation.Count == 0)
                    {
                        // The publisher's time stands still from here to the first read.
                        receiveClock?.Stop();
                        reservation = await applicationJobQueue
                            .AcquireBatchAsync(
                                ZLinkReceiveBatchBudget.MaximumRecords,
                                cancellationToken,
                                ZLinkApplicationJobOrigin.RemoteWithoutPause
                            )
                            .ConfigureAwait(false);
                    }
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
                            var recordBytes = ZLinkReceiveBatchBudget.MeasureParts(
                                topicMessage!.Parts
                            );
                            admission = reservation.Claim(recordBytes)!;
                            bytes = checked(bytes + recordBytes);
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
                            // What the first read after a wait found is recorded by now.
                            receiveClock?.Resume();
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

    private static bool IsReadable(ZLinkBackendSocketReadiness readiness) =>
        (
            readiness
            & (
                ZLinkBackendSocketReadiness.Readable
                | ZLinkBackendSocketReadiness.Error
                | ZLinkBackendSocketReadiness.Priority
            )
        ) != 0;

    internal readonly record struct ClientServerDispatchWork(
        Received Received,
        ZLinkApplicationJobQueueLease Admission,
        (
            ZLinkEnvelopeHeader? Header,
            ZLinkEnvelopeProtocolException? Error,
            ZLinkMultipartPayloadView Payload
        )? Envelope,
        DateTimeOffset ReceivedAt,
        bool Accepted,
        long ReceivedTimestamp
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
