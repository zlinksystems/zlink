using System.Diagnostics;
using Systems.Zlink;

internal static class PerfReqRep
{
    internal static int RunDealerRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var replier = context.CreateRouterSocket();
        using var requester = context.CreateDealerSocket();
        requester.SetRoutingId(RoutingId.From("CLIENT"u8));
        SingleSockets.Connect(options, replier, requester);
        return Run(options, requester, replier, requester.Request);
    }

    internal static int RunRouterRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var replier = context.CreateRouterSocket();
        using var requester = context.CreateRouterSocket();
        RoutingId target = RoutingId.From("SERVER"u8);
        replier.SetRoutingId(target);
        requester.SetRoutingId(RoutingId.From("CLIENT"u8));
        requester.Options.Mandatory = true;
        SingleSockets.Connect(options, replier, requester);
        return Run(options, requester, replier, () => requester.Request(target));
    }

    internal static int DefaultBatchCount(int size) => size switch
    {
        64 or 256 or 1024 => 1024,
        4096 => 466,
        16384 => 7,
        65536 => 1,
        _ => throw new ArgumentOutOfRangeException(nameof(size), size,
            "REQREP requires a message size in the policy batch table."),
    };

    private static int Run(PerfOptions options, ISocket requester,
        IRouterSocket replier, Func<RequestOperation> request)
    {
        var batch = new SingleBatch(options, DefaultBatchCount(options.Size));
        var pending = new Task<IReadOnlyList<Message>>?[batch.Count];
        var timeout = TimeSpan.FromMilliseconds(options.RcvTimeoutMs);
        using var requestEnvelope = Received.Create();
        Func<RecvFlags, bool> receive = flags => replier.Recv(requestEnvelope, flags);
        using var poller = Zlink.CreatePoller();
        var events = new PollEvent[1];

        // This public registration assigns completion progress to Poller.Wait
        // on the calling thread. No continuations are attached to the tasks.
        poller.Add(requester, PollEventFlags.PollCompletion, 0);
        try
        {
            return batch.Run(requester, replier, RunBatch);
        }
        finally
        {
            foreach (var task in pending)
                if (task is { IsCompletedSuccessfully: true })
                    DisposeParts(task.GetAwaiter().GetResult());
        }

        void RunBatch()
        {
            for (int i = 0; i < batch.Count; i++)
            {
                using var payload = Message.From(batch.StampPayload());
                using var tail = PerfSocketIo.MeasurementPartCount == 2
                    ? Message.Allocate(0) : null;
                var operation = request().Message(payload).Timeout(timeout);
                if (tail != null)
                    operation.Message(tail);
                RequestSubmission submitted = operation.Async();
                if (submitted.Result != SubmitResult.Ok)
                    throw new InvalidOperationException(
                        $"Request submit {i + 1}/{batch.Count} returned {submitted.Result}.");
                pending[i] = submitted.Reply;
            }

            for (int i = 0; i < batch.Count; i++)
            {
                SingleBatch.ReceiveBatchPart(receive, i);
                var parts = requestEnvelope.Parts;
                // Echo the received parts so the requester can complete the
                // exchange and apply the same measurement rules as one-way.
                var reply = requestEnvelope.Reply().Message(parts[0]);
                for (int part = 1; part < parts.Count; part++)
                    reply.Message(parts[part]);
                reply.Submit();
            }

            for (int i = 0; i < batch.Count; i++)
            {
                var completion = pending[i]!;
                while (!completion.IsCompleted)
                {
                    if (poller.Wait(events, timeout) == 0 && !completion.IsCompleted)
                        throw new TimeoutException("Timed out completing a batch reply.");
                }

                long completedAt = Stopwatch.GetTimestamp();
                var parts = completion.GetAwaiter().GetResult();
                pending[i] = null;
                try
                {
                    batch.Record(parts, completedAt);
                }
                finally
                {
                    DisposeParts(parts);
                }
            }
        }
    }

    private static void DisposeParts(IReadOnlyList<Message> parts)
    {
        foreach (Message part in parts)
            part.Dispose();
    }
}
