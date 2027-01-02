using Microsoft.Extensions.Logging;

namespace Zlink.Framework.Runtime.Channels;

/// <summary>What Core answered to one reply submit.</summary>
internal enum ZLinkReplySubmitResult
{
    Sent,
    NoRoom,
    ConnectionEnded,
    Terminated,
    TooLarge,
    Refused,
}

/// <summary>The ROUTER as the reply queue uses it. No call waits.</summary>
internal interface IZLinkClientServerReplyRouter
{
    ZLinkReplySubmitResult Reply(
        RoutingId routingId,
        ReplyToken? replyToken,
        Message message,
        out Exception? error
    );

    /// <summary>Returns false when the RID already has another connection or none.</summary>
    bool DisconnectRoute(RoutingId routingId, ulong routeGeneration);
}

/// <summary>
/// Counts the bytes of waiting replies as job memory. The queue calls it inside its lock, so an
/// implementation neither waits nor calls back.
/// </summary>
internal interface IZLinkClientServerReplyMemory
{
    void AddReplyMemory(long payloadBytes);

    void ReleaseReplyMemory(long payloadBytes);
}

internal sealed class ZLinkClientServerReplyRouter : IZLinkClientServerReplyRouter
{
    private readonly IRouterSocket router;

    internal ZLinkClientServerReplyRouter(IRouterSocket router)
    {
        this.router = router;
        // A reply that finds no room comes back at once (client-server channel section 5.4).
        router.Options.SendTimeout = TimeSpan.Zero;
    }

    public ZLinkReplySubmitResult Reply(
        RoutingId routingId,
        ReplyToken? replyToken,
        Message message,
        out Exception? error
    )
    {
        try
        {
            router.Reply(routingId, replyToken!).Message(message).Submit();
            error = null;
            return ZLinkReplySubmitResult.Sent;
        }
        catch (ZlinkSubmitException failure)
        {
            error = failure;
            return failure.Result switch
            {
                ZlinkSubmitException.ErrorCode.Backpressured => ZLinkReplySubmitResult.NoRoom,
                ZlinkSubmitException.ErrorCode.NotConnected
                or ZlinkSubmitException.ErrorCode.NotFound =>
                    ZLinkReplySubmitResult.ConnectionEnded,
                ZlinkSubmitException.ErrorCode.Terminated => ZLinkReplySubmitResult.Terminated,
                _ => failure.IsMessageTooLarge
                    ? ZLinkReplySubmitResult.TooLarge
                    : ZLinkReplySubmitResult.Refused,
            };
        }
    }

    public bool DisconnectRoute(RoutingId routingId, ulong routeGeneration)
    {
        foreach (var route in router.RoutesSnapshot())
        {
            if (route.RoutingId != routingId)
                continue;
            if (route.RouteGeneration != routeGeneration)
                return false;
            try
            {
                router.DisconnectRid(routingId);
                return true;
            }
            catch (ZlinkConnectException failure)
                when (failure.Result == ZlinkConnectException.ErrorCode.NotFound)
            {
                return false;
            }
        }
        return false;
    }
}

/// <summary>
/// Where a reply goes, and what answers the same request with an error. A value, so a reply
/// that Core takes at once leaves nothing behind.
/// </summary>
internal readonly struct ZLinkClientServerReplyRequest
{
    internal ZLinkClientServerReplyRequest(
        RoutingId routingId,
        ReplyToken? replyToken,
        ulong routeGeneration,
        ZLinkEnvelopeHeader header,
        DateTimeOffset? receivedAt = null,
        long receivedTimestamp = 0
    )
    {
        RoutingId = routingId;
        ReplyToken = replyToken;
        RouteGeneration = routeGeneration;
        Header = header;
        DispatchHeader = ZLinkDispatchHeader.From(header);
        ReceivedAt = receivedAt;
        ReceivedTimestamp = receivedTimestamp;
    }

    internal ZLinkClientServerReplyRequest(
        RoutingId routingId,
        ReplyToken? replyToken,
        ulong routeGeneration,
        in ZLinkDispatchHeader dispatchHeader,
        DateTimeOffset? receivedAt = null,
        long receivedTimestamp = 0
    )
    {
        RoutingId = routingId;
        ReplyToken = replyToken;
        RouteGeneration = routeGeneration;
        Header = null;
        DispatchHeader = dispatchHeader;
        ReceivedAt = receivedAt;
        ReceivedTimestamp = receivedTimestamp;
    }

    internal RoutingId RoutingId { get; }
    internal ReplyToken? ReplyToken { get; }
    internal ulong RouteGeneration { get; }
    internal ZLinkEnvelopeHeader? Header { get; }
    internal ZLinkDispatchHeader DispatchHeader { get; }
    internal DateTimeOffset? ReceivedAt { get; }

    /// <summary>Monotonic time of the same moment as <see cref="ReceivedAt"/>.</summary>
    internal long ReceivedTimestamp { get; }
}

/// <summary>A reply whose end the queue decides after the submit returned.</summary>
internal sealed class ZLinkWaitingReply(
    ZLinkClientServerReplyRequest request,
    Message? message,
    object gate
)
{
    internal readonly ZLinkClientServerReplyRequest Request = request;
    internal Message? Message = message;
    internal ZLinkWaitingReply? Next;
    internal long EnqueuedRound;
    internal long ExpiresAt = long.MaxValue;
    internal bool Replaced;

    /// <summary>The queue recorded the end of this reply itself.</summary>
    internal bool Recorded;

    /// <summary>The reply left the queue: Core took it, or it was dropped.</summary>
    internal bool Ended;

    /// <summary>What job memory holds for this reply; negative while it does not wait.</summary>
    internal long CountedBytes = -1;
    private ZLinkDispatchFlowScope _sentScope;
    private ZLinkDispatchErrorReporter? _sentReporter;

    /// <summary>Records Replied once Core has the reply: now, or when the queue sends it.</summary>
    internal void RecordWhenSent(
        ZLinkDispatchFlowScope scope,
        ZLinkDispatchErrorReporter dispatchErrors
    )
    {
        lock (gate)
        {
            if (!Ended)
            {
                _sentScope = scope;
                _sentReporter = dispatchErrors;
                return;
            }
            if (Recorded)
                return;
        }
        scope.Trace(dispatchErrors, ZLinkMessageFlowOutcome.Replied);
    }

    internal bool TryTakeSentRecord(
        out (ZLinkDispatchFlowScope Scope, ZLinkDispatchErrorReporter Reporter) record
    )
    {
        record = (_sentScope, _sentReporter!);
        return _sentReporter is not null && !Recorded;
    }
}

/// <summary>
/// Replies of one ClientServer Server that Core had no room for, in order for each Client
/// connection. No thread waits for room. The thread that made a reply submits it once when
/// nothing waits for that connection. Only the receive loop of the ROUTER submits a waiting
/// reply again: when the ROUTER becomes writable or every 5 ms, and not at all while no reply
/// waits (client-server channel section 5.4).
/// </summary>
internal sealed class ZLinkClientServerReplyQueue
{
    internal static readonly TimeSpan RetryInterval = TimeSpan.FromMilliseconds(5);

    // How far apart the clocks of the two hosts may be.
    private static readonly TimeSpan DeadlineClockMargin = TimeSpan.FromSeconds(2);

    // A connection that takes no reply for this long is ended.
    private static readonly TimeSpan StalledConnection = TimeSpan.FromSeconds(60);
    private static readonly EventId ReplyWaitStalledEventId = new(
        28004,
        "zlink.runtime.client_server.reply_wait_stalled"
    );
    private const int StripeCount = 16;

    private readonly string _channelName;
    private readonly IZLinkClientServerReplyRouter _router;
    private readonly ZLinkCodecRegistryBuilder _codecs;
    private readonly ZLinkDispatchErrorReporter? _dispatchErrors;
    private readonly ILogger? _logger;
    private readonly TimeProvider _clock;
    private readonly IZLinkClientServerReplyMemory? _memory;
    private readonly ZLinkChannelReplyGate? _replyGate;
    private readonly string? _serverRid;
    private readonly long _stalledTimestamps;
    private readonly long _retryIntervalTimestamps;

    // One lock for the connections that share a stripe. A submit to Core, the place of a reply
    // in its connection and the job memory change inside it; records and wakes happen after it.
    private readonly Stripe[] _stripes = new Stripe[StripeCount];
    private readonly Outcome _retryOutcome = new();
    private readonly object _emptyGate = new();
    private TaskCompletionSource? _empty;
    private Action? _wake;
    private Action<Exception>? _report;
    private int _waitingConnections;
    private long _retryRound;
    private long _nextRetryAt;
    private volatile bool _progressed;
    private volatile bool _expiredWaiting;
    private volatile bool _closed;

    internal ZLinkClientServerReplyQueue(
        string channelName,
        IZLinkClientServerReplyRouter router,
        ZLinkCodecRegistryBuilder codecs,
        ZLinkDispatchErrorReporter? dispatchErrors = null,
        ILogger? logger = null,
        TimeProvider? clock = null,
        IZLinkClientServerReplyMemory? memory = null,
        string? serverRid = null,
        ZLinkChannelReplyGate? replyGate = null
    )
    {
        _channelName = channelName;
        _router = router;
        _codecs = codecs;
        _dispatchErrors = dispatchErrors;
        _logger = logger;
        _clock = clock ?? TimeProvider.System;
        _memory = memory;
        _serverRid = serverRid;
        _replyGate = replyGate;
        _stalledTimestamps = ToTimestamps(StalledConnection);
        _retryIntervalTimestamps = ToTimestamps(RetryInterval);
        for (var index = 0; index < _stripes.Length; index++)
            _stripes[index] = new Stripe();
    }

    internal bool HasWaiting => Volatile.Read(ref _waitingConnections) != 0;

    /// <summary>How many replies wait now, over every connection.</summary>
    internal int WaitingReplies
    {
        get
        {
            var waiting = 0;
            foreach (var stripe in _stripes)
                lock (stripe)
                    foreach (var connection in stripe.Connections.Values)
                        waiting += connection.Count;
            return waiting;
        }
    }

    // The time for replies has passed: nothing is submitted any more (section 6, step 4).
    private bool Expired => _replyGate?.Remaining == TimeSpan.Zero;

    /// <summary>How long the receive loop waits before the next <see cref="Retry"/>.</summary>
    internal TimeSpan RetryDelay
    {
        get
        {
            if (!HasWaiting)
                return Timeout.InfiniteTimeSpan;
            var next = Volatile.Read(ref _nextRetryAt);
            if (next == 0)
                return RetryInterval;
            var remaining = next - _clock.GetTimestamp();
            if (remaining <= 0)
                return TimeSpan.Zero;
            var ticks = (long)(
                (Int128)remaining * TimeSpan.TicksPerSecond / _clock.TimestampFrequency
            );
            var span = TimeSpan.FromTicks(ticks);
            return span < RetryInterval ? span : RetryInterval;
        }
    }

    /// <summary>
    /// Another connection can hold the writable signal up, so a round that sent nothing waits
    /// for the interval.
    /// </summary>
    internal bool WantsWritable => HasWaiting && _progressed;

    /// <summary>
    /// The receive loop gives the call that wakes it for the first waiting reply, and where a
    /// failed disconnect or record is reported.
    /// </summary>
    internal void Attach(Action wake, Action<Exception>? report = null)
    {
        Volatile.Write(ref _report, report);
        Volatile.Write(ref _wake, wake);
    }

    /// <summary>
    /// Takes the message. Returns null when Core took the reply, and otherwise the reply whose
    /// end the queue decides. Throws only when the submit failed before Core gave a result.
    /// </summary>
    internal ZLinkWaitingReply? Submit(in ZLinkClientServerReplyRequest request, Message message)
    {
        var key = new ConnectionKey(request.RoutingId, request.RouteGeneration);
        var stripe = StripeOf(key);
        Outcome? outcome = null;
        ZLinkWaitingReply reply;
        var wake = false;
        lock (stripe)
        {
            if (_closed)
            {
                reply = new ZLinkWaitingReply(request, message, stripe);
                Drop(reply, ZLinkDispatchErrorReason.Shutdown, null, ref outcome);
            }
            else
            {
                WaitingConnection? connection = null;
                if (stripe.Connections.Count != 0)
                    stripe.Connections.TryGetValue(key, out connection);
                if (connection is null)
                {
                    ZLinkReplySubmitResult result;
                    Exception? error;
                    try
                    {
                        result = _router.Reply(
                            request.RoutingId,
                            request.ReplyToken,
                            message,
                            out error
                        );
                    }
                    catch
                    {
                        message.Dispose();
                        throw;
                    }
                    if (result == ZLinkReplySubmitResult.Sent)
                    {
                        message.Dispose();
                        return null;
                    }
                    reply = new ZLinkWaitingReply(request, message, stripe);
                    if (!Settle(reply, result, error, ref outcome, out _))
                        connection = new WaitingConnection(key);
                }
                else
                    reply = new ZLinkWaitingReply(request, message, stripe);
                // A handler may return after the deadline. It still has its immediate
                // submit, but cannot wait for send space or bypass an earlier reply.
                if (connection is not null && Expired)
                    Drop(reply, ZLinkDispatchErrorReason.Shutdown, null, ref outcome);
                else if (connection is not null)
                {
                    try
                    {
                        var now = _clock.GetTimestamp();
                        if (!reply.Replaced)
                        {
                            reply.ExpiresAt = ExpiresAt(in request);
                            if (now >= reply.ExpiresAt)
                                ReplaceExpired(reply, ref outcome);
                        }
                        var first = connection.Head is null;
                        reply.EnqueuedRound = Volatile.Read(ref _retryRound);
                        Append(connection, reply);
                        if (first)
                        {
                            // The connection is registered only with a reply in it.
                            stripe.Connections.Add(key, connection);
                            connection.StalledSince = now;
                            if (Interlocked.Increment(ref _waitingConnections) == 1)
                            {
                                Volatile.Write(ref _nextRetryAt, 0);
                                _progressed = true;
                                wake = true;
                            }
                        }
                    }
                    catch
                    {
                        // Nothing was linked: the reply is not left waiting.
                        reply.Message?.Dispose();
                        reply.Message = null;
                        throw;
                    }
                }
            }
        }
        Publish(outcome);
        if (wake)
            Volatile.Read(ref _wake)?.Invoke();
        return reply;
    }

    /// <summary>
    /// Records a reply that was not submitted because the Server is closing. Returns null when
    /// nothing is recorded.
    /// </summary>
    internal ZLinkWaitingReply? Refuse(in ZLinkClientServerReplyRequest request)
    {
        if (_dispatchErrors is not { Enabled: true })
            return null;
        Outcome? outcome = null;
        var reply = new ZLinkWaitingReply(request, null, this);
        Drop(reply, ZLinkDispatchErrorReason.Shutdown, null, ref outcome);
        Publish(outcome);
        return reply;
    }

    /// <summary>
    /// Runs <see cref="Retry"/> only when the socket became writable, the previous round made
    /// progress, the shutdown reply deadline passed, or the 5 ms backoff interval elapsed.
    /// </summary>
    internal void RetryIfDue(bool writableReady)
    {
        if (!HasWaiting)
            return;
        if (!Expired && !writableReady && !WantsWritable)
        {
            var next = Volatile.Read(ref _nextRetryAt);
            if (next != 0 && _clock.GetTimestamp() < next)
                return;
        }
        Retry();
    }

    /// <summary>
    /// Submits the waiting replies again, connection by connection from the front. Only the
    /// receive loop of the ROUTER calls it, so one caller at a time.
    /// </summary>
    internal void Retry()
    {
        if (!HasWaiting)
            return;
        if (Expired)
        {
            // A drain that waits for these replies did not finish, so it is not told they left.
            _expiredWaiting = true;
            Volatile.Write(ref _nextRetryAt, 0);
            DropWaiting();
            return;
        }
        Outcome? outcome = _retryOutcome;
        var round = Interlocked.Increment(ref _retryRound);
        var roundStart = _clock.GetTimestamp();
        var progressed = false;
        var emptied = false;
        var expired = false;
        try
        {
            foreach (var stripe in _stripes)
            {
                lock (stripe)
                {
                    if (stripe.Connections.Count == 0)
                        continue;
                    try
                    {
                        progressed |= RetryStripe(
                            stripe,
                            round,
                            roundStart,
                            out expired,
                            ref outcome
                        );
                    }
                    finally
                    {
                        // A connection stays registered only with a reply in it.
                        foreach (var connection in stripe.Connections.Values)
                            if (connection.Head is null)
                                stripe.Emptied.Add(connection.Key);
                        foreach (var key in stripe.Emptied)
                            stripe.Connections.Remove(key);
                        if (
                            stripe.Emptied.Count != 0
                            && Interlocked.Add(ref _waitingConnections, -stripe.Emptied.Count) == 0
                        )
                            emptied = true;
                        stripe.Emptied.Clear();
                    }
                }
                Publish(outcome);
                if (expired)
                {
                    emptied = false;
                    _expiredWaiting = true;
                    Volatile.Write(ref _nextRetryAt, 0);
                    DropWaiting();
                    return;
                }
            }
            _progressed = progressed;
            Volatile.Write(
                ref _nextRetryAt,
                !progressed && HasWaiting ? _clock.GetTimestamp() + _retryIntervalTimestamps : 0
            );
        }
        finally
        {
            if (emptied)
                SignalEmpty();
        }
    }

    private bool RetryStripe(
        Stripe stripe,
        long round,
        long roundStart,
        out bool expired,
        ref Outcome? outcome
    )
    {
        var progressed = false;
        expired = false;
        foreach (var connection in stripe.Connections.Values)
        {
            if (roundStart >= connection.NextExpiry)
                ReplaceExpiredReplies(connection, roundStart, ref outcome);
            // Only replies already waiting when this round started are submitted in this round.
            while (connection.Head is { } reply && reply.EnqueuedRound < round)
            {
                if (Expired)
                {
                    expired = true;
                    break;
                }
                // The round can have taken long before it reaches this reply.
                if (
                    !reply.Replaced
                    && reply.ExpiresAt != long.MaxValue
                    && _clock.GetTimestamp() >= reply.ExpiresAt
                )
                {
                    ReplaceExpired(reply, ref outcome);
                    if (Expired)
                    {
                        expired = true;
                        break;
                    }
                }
                if (
                    !Settle(reply, Resubmit(reply, out var error), error, ref outcome, out var sent)
                )
                    break;
                connection.Head = reply.Next;
                if (connection.Head is null)
                    connection.Tail = null;
                reply.Next = null;
                connection.Count--;
                CountBytes(reply, -1);
                // The 60 seconds count from the moment Core took a reply.
                if (sent)
                    connection.StalledSince = _clock.GetTimestamp();
                progressed = true;
            }
            if (expired)
                break;
            if (
                connection.Head is not null
                && _clock.GetTimestamp() - connection.StalledSince >= _stalledTimestamps
            )
                EndStalled(connection, ref outcome);
        }
        return progressed;
    }

    /// <summary>
    /// Completes when the waiting replies have left, or when the receive loop has ended.
    /// </summary>
    internal Task WhenEmpty()
    {
        if (!HasWaiting && (!_expiredWaiting || _closed))
            return Task.CompletedTask;
        lock (_emptyGate)
        {
            if (!HasWaiting && (!_expiredWaiting || _closed))
                return Task.CompletedTask;
            return (
                _empty ??= new TaskCompletionSource(
                    TaskCreationOptions.RunContinuationsAsynchronously
                )
            ).Task;
        }
    }

    /// <summary>
    /// Drops every waiting reply and every reply that comes later. A submit in progress ends
    /// first, because it holds the lock of its connection.
    /// </summary>
    internal void Close()
    {
        _closed = true;
        DropWaiting();
        SignalEmpty();
    }

    private void DropWaiting()
    {
        Outcome? outcome = null;
        foreach (var stripe in _stripes)
        {
            lock (stripe)
            {
                foreach (var connection in stripe.Connections.Values)
                    DropAll(connection, ZLinkDispatchErrorReason.Shutdown, ref outcome);
                Interlocked.Add(ref _waitingConnections, -stripe.Connections.Count);
                stripe.Connections.Clear();
            }
            Publish(outcome);
        }
    }

    private void Append(WaitingConnection connection, ZLinkWaitingReply reply)
    {
        CountBytes(reply, reply.Message!.Size);
        if (connection.Tail is null)
            connection.Head = reply;
        else
            connection.Tail.Next = reply;
        connection.Tail = reply;
        connection.Count++;
        if (!reply.Replaced && reply.ExpiresAt < connection.NextExpiry)
            connection.NextExpiry = reply.ExpiresAt;
    }

    private ZLinkReplySubmitResult Resubmit(ZLinkWaitingReply reply, out Exception? error)
    {
        try
        {
            return _router.Reply(
                reply.Request.RoutingId,
                reply.Request.ReplyToken,
                reply.Message!,
                out error
            );
        }
        catch (Exception failure)
        {
            error = failure;
            return ZLinkReplySubmitResult.Refused;
        }
    }

    // Applies the result of a submit. Returns false when the reply stays where it is, and
    // tells whether Core took it.
    private bool Settle(
        ZLinkWaitingReply reply,
        ZLinkReplySubmitResult result,
        Exception? error,
        ref Outcome? outcome,
        out bool sent
    )
    {
        while (true)
        {
            sent = result == ZLinkReplySubmitResult.Sent;
            switch (result)
            {
                case ZLinkReplySubmitResult.Sent:
                    if (reply.TryTakeSentRecord(out var record))
                        (outcome ??= new Outcome()).Sent.Add(record);
                    End(reply);
                    return true;
                case ZLinkReplySubmitResult.NoRoom:
                    return false;
                case ZLinkReplySubmitResult.Terminated:
                    Drop(reply, ZLinkDispatchErrorReason.Shutdown, error, ref outcome);
                    return true;
                case ZLinkReplySubmitResult.ConnectionEnded:
                    Drop(reply, ZLinkDispatchErrorReason.StaleTarget, error, ref outcome);
                    return true;
            }
            // A replaced reply that Core refuses again stays for the next round.
            if (reply.Replaced)
                return false;
            ReplaceRejected(reply, result == ZLinkReplySubmitResult.TooLarge, error, ref outcome);
            if (Expired)
            {
                Drop(reply, ZLinkDispatchErrorReason.Shutdown, error, ref outcome);
                return true;
            }
            result = Resubmit(reply, out error);
        }
    }

    // Core ends the reply tokens of a connection only together with the connection.
    private void EndStalled(WaitingConnection connection, ref Outcome? outcome)
    {
        bool ended;
        try
        {
            ended = _router.DisconnectRoute(
                connection.Key.RoutingId,
                connection.Key.RouteGeneration
            );
        }
        catch (Exception failure)
        {
            // Whether the connection ended is unknown, so its replies and tokens stay.
            connection.StalledSince = _clock.GetTimestamp();
            (outcome ??= new Outcome()).Failures.Add(failure);
            return;
        }
        if (ended)
            (outcome ??= new Outcome()).Stalled.Add((connection.Key.RoutingId, connection.Count));
        DropAll(connection, ZLinkDispatchErrorReason.StaleTarget, ref outcome);
    }

    private void DropAll(
        WaitingConnection connection,
        ZLinkDispatchErrorReason reason,
        ref Outcome? outcome
    )
    {
        for (var reply = connection.Head; reply is not null; )
        {
            var next = reply.Next;
            reply.Next = null;
            CountBytes(reply, -1);
            Drop(reply, reason, null, ref outcome);
            reply = next;
        }
        connection.Head = null;
        connection.Tail = null;
        connection.Count = 0;
    }

    private void ReplaceExpiredReplies(WaitingConnection connection, long now, ref Outcome? outcome)
    {
        connection.NextExpiry = long.MaxValue;
        for (var reply = connection.Head; reply is not null; reply = reply.Next)
        {
            if (reply.Replaced)
                continue;
            if (now >= reply.ExpiresAt)
                ReplaceExpired(reply, ref outcome);
            else if (reply.ExpiresAt < connection.NextExpiry)
                connection.NextExpiry = reply.ExpiresAt;
        }
    }

    private void ReplaceExpired(ZLinkWaitingReply reply, ref Outcome? outcome)
    {
        var error = new ZLinkFrameworkException(
            ZLinkFrameworkErrorKind.DeadlineExceeded,
            $"Channel '{_channelName}' reply had no room to leave before the request deadline."
        );
        Replace(reply, error);
        Record(
            reply,
            ZLinkDispatchErrorReason.Backpressure,
            ZLinkDispatchErrorAction.ReplyError,
            error,
            ref outcome
        );
    }

    private void ReplaceRejected(
        ZLinkWaitingReply reply,
        bool tooLarge,
        Exception? cause,
        ref Outcome? outcome
    )
    {
        Replace(
            reply,
            tooLarge
                ? new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.Rejected,
                    $"ClientServer reply failed for '{_channelName}' because the message exceeds the socket maximum size.",
                    ZLinkRetryAdvice.DoNotRetry,
                    cause
                )
                : new ZLinkFrameworkException(
                    ZLinkFrameworkErrorKind.InternalFailure,
                    $"Channel '{_channelName}' reply was not accepted.",
                    ZLinkRetryAdvice.DoNotRetry,
                    cause
                )
        );
        Record(
            reply,
            ZLinkDispatchErrorReason.ReplyPathMissing,
            ZLinkDispatchErrorAction.ReplyError,
            cause,
            ref outcome
        );
    }

    // A reply without an answer would leave its token in Core until the connection ends.
    private void Replace(ZLinkWaitingReply reply, ZLinkFrameworkException error)
    {
        var header = reply.Request.DispatchHeader;
        Message replacement;
        using (
            ZLinkFlowContext.Enter(
                header.FlowId,
                header.FlowOrigin,
                _dispatchErrors?.Flow.CaptureEnabled ?? false,
                ZLinkFlowOrigin.Inbound,
                createIfAbsent: false
            )
        )
        {
            var errorHeader = ZLinkChannelReplyWriter.CreateErrorHeaderWrite(
                _channelName,
                in header,
                error,
                forceFrameworkOrigin: true
            );
            replacement = ZLinkEnvelopeCodec.EncodeChannelRecordMessage(
                in errorHeader,
                null,
                null,
                _codecs
            );
        }
        reply.Message?.Dispose();
        reply.Message = replacement;
        reply.Replaced = true;
        if (reply.CountedBytes >= 0)
            CountBytes(reply, replacement.Size);
    }

    private void CountBytes(ZLinkWaitingReply reply, long bytes)
    {
        var counted = reply.CountedBytes;
        reply.CountedBytes = bytes;
        if (_memory is null)
            return;
        if (bytes >= 0)
            _memory.AddReplyMemory(bytes);
        if (counted >= 0)
            _memory.ReleaseReplyMemory(counted);
    }

    private void Drop(
        ZLinkWaitingReply reply,
        ZLinkDispatchErrorReason reason,
        Exception? error,
        ref Outcome? outcome
    )
    {
        End(reply);
        Record(reply, reason, ZLinkDispatchErrorAction.Drop, error, ref outcome);
    }

    private static void End(ZLinkWaitingReply reply)
    {
        reply.Message?.Dispose();
        reply.Message = null;
        reply.Ended = true;
    }

    private void Record(
        ZLinkWaitingReply reply,
        ZLinkDispatchErrorReason reason,
        ZLinkDispatchErrorAction action,
        Exception? error,
        ref Outcome? outcome
    )
    {
        reply.Recorded = true;
        if (_dispatchErrors is not { Enabled: true })
            return;
        var header = reply.Request.DispatchHeader;
        (outcome ??= new Outcome()).Records.Add(
            new ZLinkDispatchFailure(
                ZLinkDispatchErrorSurface.Channel,
                ZLinkDispatchMessageKind.Request,
                reason,
                action,
                header.MessageName,
                _channelName,
                CorrelationId: header.CorrelationId,
                Exception: error,
                ServerRid: _serverRid,
                FlowId: header.FlowId,
                FlowOrigin: header.FlowOrigin
            )
        );
    }

    // Runs outside every lock of the queue: a record reaches the application's logging.
    private void Publish(Outcome? outcome)
    {
        if (outcome is null)
            return;
        try
        {
            foreach (var record in outcome.Records)
                Guard(static (queue, record) => queue._dispatchErrors!.Report(record), record);
            foreach (var sent in outcome.Sent)
                Guard(
                    static (_, sent) =>
                        sent.Scope.Trace(sent.Reporter, ZLinkMessageFlowOutcome.Replied),
                    sent
                );
            foreach (var (routingId, waiting) in outcome.Stalled)
                Guard(
                    static (queue, stalled) =>
                        queue._logger?.LogError(
                            ReplyWaitStalledEventId,
                            "zlink.runtime.client_server.reply_wait_stalled server_channel={server_channel} client_rid={client_rid} waiting_replies={waiting_replies}",
                            queue._channelName,
                            stalled.routingId.ToString(),
                            stalled.waiting
                        ),
                    (routingId, waiting)
                );
            foreach (var failure in outcome.Failures)
                ReportFailure(failure);
        }
        finally
        {
            outcome.Clear();
        }
    }

    // One record that fails does not take the others with it.
    private void Guard<T>(Action<ZLinkClientServerReplyQueue, T> publish, T value)
    {
        try
        {
            publish(this, value);
        }
        catch (Exception failure)
        {
            ReportFailure(failure);
        }
    }

    private void ReportFailure(Exception failure)
    {
        try
        {
            if (Volatile.Read(ref _report) is { } report)
            {
                report(failure);
                return;
            }
        }
        catch (Exception reporting)
        {
            ZLinkFrameworkDebugLog.TaskFailure($"client-server-reply:{_channelName}", reporting);
        }
        ZLinkFrameworkDebugLog.TaskFailure($"client-server-reply:{_channelName}", failure);
    }

    private void SignalEmpty()
    {
        TaskCompletionSource? empty;
        lock (_emptyGate)
        {
            if (HasWaiting)
                return;
            empty = _empty;
            _empty = null;
        }
        empty?.TrySetResult();
    }

    private Stripe StripeOf(ConnectionKey key) =>
        _stripes[(int)((uint)key.GetHashCode() % StripeCount)];

    internal static int StripeIndexForTesting(RoutingId routingId, ulong routeGeneration) =>
        (int)((uint)new ConnectionKey(routingId, routeGeneration).GetHashCode() % StripeCount);

    // A deadline that had passed when the request arrived says only that the clocks differ.
    private long ExpiresAt(in ZLinkClientServerReplyRequest request)
    {
        if (request.ReceivedAt is not { } receivedAt)
            return long.MaxValue;
        DateTimeOffset deadline;
        if (request.DispatchHeader.Deadline is { } known)
            deadline = known;
        else if (!TryParseDeadline(request.DispatchHeader.DeadlineText, out deadline))
            return long.MaxValue;
        var remaining = deadline - receivedAt;
        if (remaining <= TimeSpan.Zero)
            return long.MaxValue;
        var expires =
            (Int128)request.ReceivedTimestamp + ToTimestamps(remaining + DeadlineClockMargin);
        return expires >= long.MaxValue ? long.MaxValue : (long)expires;
    }

    private long ToTimestamps(TimeSpan time) =>
        (long)
            Int128.Min(
                long.MaxValue,
                (Int128)time.Ticks * _clock.TimestampFrequency / TimeSpan.TicksPerSecond
            );

    /// <summary>
    /// Reads an RFC 3339 time: any number of fraction digits, and Z or a numeric offset.
    /// </summary>
    internal static bool TryParseDeadline(string? text, out DateTimeOffset deadline)
    {
        deadline = default;
        if (text is null || text.Length < 20)
            return false;
        var value = text.AsSpan();
        if (
            value[4] != '-'
            || value[7] != '-'
            || (value[10] | 0x20) != 't'
            || value[13] != ':'
            || value[16] != ':'
            || !TryDigits(value[..4], out var year)
            || !TryDigits(value.Slice(5, 2), out var month)
            || !TryDigits(value.Slice(8, 2), out var day)
            || !TryDigits(value.Slice(11, 2), out var hour)
            || !TryDigits(value.Slice(14, 2), out var minute)
            || !TryDigits(value.Slice(17, 2), out var second)
        )
            return false;
        var index = 19;
        long fraction = 0;
        if (value[index] == '.')
        {
            var first = ++index;
            for (
                var scale = TimeSpan.TicksPerSecond / 10;
                index < value.Length && char.IsAsciiDigit(value[index]);
                index++, scale /= 10
            )
                fraction += (value[index] - '0') * scale;
            if (index == first)
                return false;
        }
        TimeSpan offset;
        if (index == value.Length - 1 && (value[index] | 0x20) == 'z')
            offset = TimeSpan.Zero;
        else if (
            index == value.Length - 6
            && (value[index] == '+' || value[index] == '-')
            && value[index + 3] == ':'
            && TryDigits(value.Slice(index + 1, 2), out var offsetHours)
            && TryDigits(value.Slice(index + 4, 2), out var offsetMinutes)
            && offsetHours <= 23
            && offsetMinutes <= 59
        )
        {
            offset = new TimeSpan(offsetHours, offsetMinutes, 0);
            if (value[index] == '-')
                offset = -offset;
        }
        else
            return false;
        try
        {
            deadline = new DateTimeOffset(year, month, day, hour, minute, second, offset).AddTicks(
                fraction
            );
            return true;
        }
        catch (ArgumentException)
        {
            return false;
        }
    }

    private static bool TryDigits(ReadOnlySpan<char> digits, out int value)
    {
        value = 0;
        foreach (var digit in digits)
        {
            if (!char.IsAsciiDigit(digit))
                return false;
            value = value * 10 + (digit - '0');
        }
        return true;
    }

    // The same RID with another route generation is another connection.
    private readonly record struct ConnectionKey(RoutingId RoutingId, ulong RouteGeneration);

    private sealed class WaitingConnection(ConnectionKey key)
    {
        internal readonly ConnectionKey Key = key;
        internal ZLinkWaitingReply? Head;
        internal ZLinkWaitingReply? Tail;
        internal int Count;
        internal long NextExpiry = long.MaxValue;

        // When the first reply began to wait or, after that, when Core took the last one.
        internal long StalledSince;
    }

    private sealed class Stripe
    {
        internal readonly Dictionary<ConnectionKey, WaitingConnection> Connections = [];
        internal readonly List<ConnectionKey> Emptied = [];
    }

    // What a turn inside the lock leaves to do after it.
    private sealed class Outcome
    {
        internal readonly List<ZLinkDispatchFailure> Records = [];
        internal readonly List<(
            ZLinkDispatchFlowScope Scope,
            ZLinkDispatchErrorReporter Reporter
        )> Sent = [];
        internal readonly List<(RoutingId RoutingId, int Waiting)> Stalled = [];
        internal readonly List<Exception> Failures = [];

        internal void Clear()
        {
            Records.Clear();
            Sent.Clear();
            Stalled.Clear();
            Failures.Clear();
        }
    }
}
