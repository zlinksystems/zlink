using System.Diagnostics;
using Systems.Zlink;

internal static class PerfReqRep
{
    // doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3
    private static readonly IReadOnlyDictionary<int, int> SingleReqRepBatch =
        new Dictionary<int, int>
        {
            [64] = SingleBatch.SingleBatchMax,
            [256] = SingleBatch.SingleBatchMax,
            [1024] = SingleBatch.SingleBatchMax,
            [4096] = 466,
            [16384] = 7,
            [65536] = 1,
        };

    internal static int RunDealerRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var replier = context.CreateRouterSocket();
        using var requester = context.CreateDealerSocket();
        requester.SetRoutingId(SingleBatch.SenderId);
        SingleSockets.Connect(options, replier, requester);
        return Run(options, requester, replier);
    }

    internal static int RunRouterRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var replier = context.CreateRouterSocket();
        using var requester = context.CreateRouterSocket();
        RoutingId target = SingleBatch.ReceiverId;
        replier.SetRoutingId(target);
        requester.SetRoutingId(SingleBatch.SenderId);
        requester.Options.Mandatory = true;
        SingleSockets.Connect(options, replier, requester);
        return Run(options, requester, replier, target);
    }

    private static int DefaultBatchCount(int size) =>
        SingleReqRepBatch.TryGetValue(size, out int count)
            ? count
            : throw new ArgumentOutOfRangeException(nameof(size), size,
                "REQREP requires a message size in doc/perf/PERF_SINGLE_TEST_POLICY.md §1.1.3.");

    private static int Run(PerfOptions options, ISocket requester,
        IRouterSocket replier, RoutingId target = default)
    {
        var dealer = requester as IDealerSocket;
        var batch = new SingleBatch(options, DefaultBatchCount(options.Size));
        var pending = new Task<IReadOnlyList<Message>>?[batch.Count];
        using var requestEnvelope = Received.Create();
        SingleBatch.ReceivePart receive = flags =>
            replier.Recv(requestEnvelope, flags)
                ? SingleBatch.CheckEnvelope(requestEnvelope, SingleBatch.SenderId, request: true) : null;
        using var receivePoller = Zlink.CreatePoller();
        receivePoller.Add(replier, PollEventFlags.PollIn, 0);
        using var poller = Zlink.CreatePoller();
        var events = new PollEvent[1];
        bool multipart = PerfSocketIo.MeasurementPartCount == 2;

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
                using var tail = multipart ? Message.Allocate(0) : null;
                var operation = (dealer != null ? dealer.Request() : ((IRouterSocket)requester).Request(target))
                    .Message(payload);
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
                var parts = batch.ReceiveBatchPart(receive, receivePoller, events, first: i == 0);
                // Echo the received parts so the requester can complete the
                // exchange and apply the same measurement rules as one-way.
                var reply = requestEnvelope.Reply().Message(parts[0]);
                for (int part = 1; part < parts.Count; part++)
                    reply.Message(parts[part]);
                reply.Submit();
            }

            // Poller.Wait dispatches a group of replies. Retire every ready
            // task before waiting again, even if an earlier request is pending.
            int remaining = batch.Count;
            while (remaining > 0)
            {
                TimeSpan timeout = batch.BatchWaitTimeout();
                poller.Wait(events, timeout);
                int before = remaining;
                for (int i = 0; i < remaining;)
                {
                    var completion = pending[i]!;
                    if (!completion.IsCompleted)
                    {
                        i++;
                        continue;
                    }

                    long completedAt = Stopwatch.GetTimestamp();
                    var parts = completion.GetAwaiter().GetResult();
                    pending[i] = pending[--remaining];
                    pending[remaining] = null;
                    try
                    {
                        batch.Record(parts, completedAt);
                    }
                    finally
                    {
                        DisposeParts(parts);
                    }
                }
                if (remaining == before && timeout == TimeSpan.Zero)
                    throw new TimeoutException("Timed out finishing the reply batch.");
            }
        }
    }

    private static void DisposeParts(IReadOnlyList<Message> parts)
    {
        for (int i = 0; i < parts.Count; i++)
            parts[i].Dispose();
    }
}
