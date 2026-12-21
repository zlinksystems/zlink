using System;
using System.Collections.Generic;
using System.Threading.Tasks;
using Systems.Zlink;
using static PerfRunner;

internal static class PerfMultiRoutedRelayServer
{
    internal static int Run(IRouterSocket server, PollManager pollManager, int size)
    {
        using var control = new RunnerControlState(size);
        using var received = Received.Create();
        var sockets = new[] { (ISocket)server };
        var masks = new PollEventFlags[1];
        var pending = new List<Task>();
        bool reservationFull = false;
        long drainDeadline = 0;

        while (true)
        {
            int waitMs = AuxiliaryPollMs;
            if (control.StopRequested)
            {
                if (!reservationFull && pending.Count == 0)
                    return 0;
                if (drainDeadline == 0)
                    drainDeadline = DeadlineTicksFromMilliseconds(ResolveMultiSendDrainTimeoutMs());
                int remaining = PerfMultiAdmissionSignal.RemainingTimeoutMilliseconds(drainDeadline);
                if (remaining <= 0)
                    throw new TimeoutException("Relay admissions did not drain.");
                waitMs = Math.Min(50, remaining);
            }

            masks[0] = PollEventFlags.PollCompletion;
            if (!reservationFull && drainDeadline == 0)
                masks[0] |= SocketPollIn;
            int count = PollSocketEvents(pollManager, sockets, masks, waitMs);
            PollEventFlags ready = count > 0 ? ReadySocketMaskAt(pollManager, 0) : PollEventFlags.None;
            bool released = false;
            for (int i = pending.Count - 1; i >= 0; --i)
            {
                if (!pending[i].IsCompleted)
                    continue;
                try
                {
                    pending[i].GetAwaiter().GetResult();
                }
                catch (ZlinkSubmitException ex) when (IsStaleRoute(ex))
                {
                    // The client disconnected before the echo was admitted.
                }
                pending[i] = pending[^1];
                pending.RemoveAt(pending.Count - 1);
                released = true;
            }

            if (reservationFull && (released || (ready & PollEventFlags.PollCompletion) != 0))
                reservationFull = !SubmitEcho(received, pending);
            if ((ready & SocketPollIn) == 0)
                continue;

            DrainRecvBurst(server, received, pending, ref reservationFull, () => control.StopRequested);
        }
    }

    internal static bool DrainRecvBurst(IRouterSocket server, Received received,
        List<Task> pending, ref bool reservationFull, Func<bool> stopRequested)
    {
        for (int burst = 0; burst < MaxBurstPerSender; ++burst)
        {
            if (reservationFull || stopRequested())
                return false;
            if (!server.Recv(received, RecvFlags.DontWait))
                return true;
            if (received.RoutingId == null || received.ReplyToken != null || received.Parts.Count is < 1 or > 2)
                throw new InvalidOperationException("Invalid relay envelope.");
            reservationFull = !SubmitEcho(received, pending);
        }
        return false;
    }

    private static bool SubmitEcho(Received received, List<Task> pending)
    {
        // Keep the received envelope intact until Core owns the attempt.
        using Message first = received.FirstPart().Copy();
        using Message? tail = received.Parts.Count == 2 ? received.Parts[1].Copy() : null;
        try
        {
            var send = received.Send().Message(first);
            if (tail != null)
                send.Message(tail);
            SendSubmission submission = send.Async();
            if (submission.Result == SubmitResult.Backpressured)
                pending.Add(submission.Admitted);
            return true;
        }
        catch (ZlinkSubmitException ex) when (IsStaleRoute(ex))
        {
            return true;
        }
        catch (ZlinkSubmitException ex) when (ex.Result == ZlinkSubmitException.ErrorCode.Backpressured
            && IsWouldBlock(ex.NativeErrno))
        {
            // No writable reservation was issued. Stop receiving until a completion releases one.
            return false;
        }
    }

    private static bool IsStaleRoute(ZlinkSubmitException error)
    {
        return error.Result == ZlinkSubmitException.ErrorCode.NotConnected
            || error.Result == ZlinkSubmitException.ErrorCode.NotFound;
    }
}
