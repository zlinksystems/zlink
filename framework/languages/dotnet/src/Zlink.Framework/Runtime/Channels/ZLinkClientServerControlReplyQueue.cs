using Zlink.Framework.Runtime.Diagnostics;
using Zlink.Framework.Runtime.Execution;
using Zlink.Framework.Runtime.Service;
using static Zlink.Framework.Runtime.Execution.ZLinkStateLaneWait;

namespace Zlink.Framework.Runtime.Channels;

// Sends the control replies of one ClientServer listener. A reply can wait for send room, so
// it leaves the receive thread here and carries values only. The replies to one peer go out in
// order, one at a time. The senders are threads of this queue: neither the application workers
// nor the ThreadPool can hold a liveness reply back.
internal sealed class ZLinkClientServerControlReplyQueue(
    string channelName,
    IRouterSocket router,
    ZLinkClientServerServerIdentity identity,
    IZLinkRuntimeFailureReporter errorSink,
    Action wakeReceive
)
{
    // A peer without send room holds one sender for at most the socket's send timeout, so the
    // others wait at most that long for every MaximumSenders such peers.
    internal const int MaximumSenders = 8;

    // Core keeps the token of a request until its reply or the end of the connection, so no
    // reply with a token is dropped. A client keeps at most three liveness requests
    // (PeerTimeout / ProbeInterval) and one hello open: a peer past this bound is disconnected.
    internal const int MaximumPendingPerPeer = 1024;

    // An ACK without a token leaves nothing open, so further ones are dropped.
    internal const int MaximumPendingAcksWithoutToken = 4;

    private readonly object _gate = new();

    // A peer has an entry while it is ready or one of its replies is being sent.
    private readonly Dictionary<RoutingId, PeerReplies> _pending = [];
    private readonly Queue<RoutingId> _ready = new();
    private readonly List<Task> _senders = [];
    private int _idle;
    private bool _stopping;

    internal void PostLivenessAck(RoutingId peer, ReplyToken? token, ulong probeId) =>
        Post(new Reply(ReplyKind.LivenessAck, peer, token, ProbeId: probeId));

    internal void PostAdmission(
        RoutingId peer,
        ReplyToken token,
        ZLinkClientServerServerIdentity.Admitting admission
    ) => Post(new Reply(ReplyKind.Admission, peer, token, Admission: admission));

    internal void PostReject(RoutingId peer, ReplyToken token) =>
        Post(new Reply(ReplyKind.Reject, peer, token));

    // Replies not started yet are dropped. The returned task ends when the replies in progress
    // have, so the router can close after it.
    internal Task StopAsync()
    {
        lock (_gate)
        {
            _stopping = true;
            Monitor.PulseAll(_gate);
            return Task.WhenAll(_senders);
        }
    }

    private void Post(Reply reply)
    {
        lock (_gate)
        {
            if (_stopping)
                return;
            if (!_pending.TryGetValue(reply.Peer, out var replies))
            {
                WakeSenderUnderLock();
                _pending.Add(reply.Peer, replies = new());
                _ready.Enqueue(reply.Peer);
            }
            if (reply.Token is null)
            {
                if (replies.AcksWithoutToken == MaximumPendingAcksWithoutToken)
                    return;
                replies.AcksWithoutToken++;
            }
            if (replies.Queue.Count < MaximumPendingPerPeer)
            {
                replies.Queue.Enqueue(reply);
                return;
            }
            replies.Clear();
        }
        Disconnect(reply.Peer);
    }

    // The end of the connection returns the tokens of the peer's requests in Core.
    private void Disconnect(RoutingId peer)
    {
        AwaitStateLane(identity.RemovePeerAsync(peer));
        try
        {
            ZLinkManagedMeshNode.DisconnectPhysicalPeer(router, peer);
        }
        catch (Exception exception)
        {
            Report(exception);
        }
        Report(
            new InvalidOperationException(
                $"The peer '{peer}' is disconnected: {MaximumPendingPerPeer} control replies to it are waiting for send room."
            )
        );
    }

    private void WakeSenderUnderLock()
    {
        if (_idle > 0)
        {
            _idle--;
            Monitor.Pulse(_gate);
        }
        else if (_senders.Count < MaximumSenders)
            _senders.Add(
                ZLinkRuntimeTaskRunner.WithoutExecutionContextFlow(
                    static queue =>
                        ZLinkRuntimeTaskRunner.StartDedicatedThread(
                            static state =>
                                ((ZLinkClientServerControlReplyQueue)state!).RunSender(),
                            queue
                        ),
                    this
                )
            );
    }

    private void RunSender()
    {
        while (TryTake(out var reply))
        {
            try
            {
                Send(reply);
            }
            catch (ZlinkSubmitException exception)
                when (exception.Result
                        is ZlinkSubmitException.ErrorCode.NotConnected
                            or ZlinkSubmitException.ErrorCode.NotFound
                )
            {
                // The peer's connection has ended, and nobody waits for this reply.
            }
            catch (Exception exception)
            {
                Report(exception);
            }
            lock (_gate)
                _ready.Enqueue(reply.Peer);
        }
    }

    private bool TryTake(out Reply reply)
    {
        lock (_gate)
        {
            while (!_stopping)
            {
                if (_ready.TryDequeue(out var peer))
                {
                    if (_pending[peer].TryDequeue(out reply))
                        return true;
                    _pending.Remove(peer);
                    continue;
                }
                _idle++;
                Monitor.Wait(_gate);
            }
        }
        reply = default;
        return false;
    }

    private void Send(Reply reply)
    {
        switch (reply.Kind)
        {
            case ReplyKind.LivenessAck:
                Submit(reply, ZLinkClientServerControlProtocol.EncodeLivenessAck(reply.ProbeId));
                break;
            case ReplyKind.Admission:
                SendAdmission(reply);
                break;
            default:
                Submit(reply, ZLinkClientServerControlProtocol.EncodeReject(reason: 1));
                break;
        }
    }

    private void SendAdmission(Reply reply)
    {
        var admission = reply.Admission!;
        var snapshot = AwaitStateLane(identity.ReadAdmissionAsync(admission));
        var sent = false;
        try
        {
            Submit(
                reply,
                ZLinkClientServerControlProtocol.EncodeAdmission(
                    identity.ToAdmission(snapshot) with
                    {
                        NormalizedEffectiveMaxMessageBytes = admission.MaximumMessageBytes,
                    }
                )
            );
            sent = true;
        }
        finally
        {
            AwaitStateLane(
                sent
                    ? identity.AdmitPeerAsync(reply.Peer, admission)
                    : identity.AbandonAdmissionAsync(reply.Peer, admission)
            );
            // The peer's liveness timing starts or resumes on the receive source.
            wakeReceive();
        }
    }

    private void Submit(Reply reply, Message message)
    {
        using (message)
            if (reply.Token is { } token)
                router.Reply(reply.Peer, token).Message(message).Submit();
            else
                router.Send(reply.Peer).Message(message).Submit();
    }

    private void Report(Exception exception)
    {
        // A stop ends the connections of the replies in progress.
        lock (_gate)
            if (_stopping)
                return;
        var name = $"client-server-dispatch:{channelName}";
        try
        {
            errorSink.ReportRuntimeTaskException(name, exception);
        }
        catch (Exception reportingFailure)
        {
            ZLinkFrameworkDebugLog.TaskFailure(name, reportingFailure);
        }
    }

    private enum ReplyKind
    {
        LivenessAck,
        Admission,
        Reject,
    }

    private readonly record struct Reply(
        ReplyKind Kind,
        RoutingId Peer,
        ReplyToken? Token,
        ulong ProbeId = 0,
        ZLinkClientServerServerIdentity.Admitting? Admission = null
    );

    private sealed class PeerReplies
    {
        internal readonly Queue<Reply> Queue = new();
        internal int AcksWithoutToken;

        internal bool TryDequeue(out Reply reply)
        {
            if (!Queue.TryDequeue(out reply))
                return false;
            if (reply.Token is null)
                AcksWithoutToken--;
            return true;
        }

        internal void Clear()
        {
            Queue.Clear();
            AcksWithoutToken = 0;
        }
    }
}
