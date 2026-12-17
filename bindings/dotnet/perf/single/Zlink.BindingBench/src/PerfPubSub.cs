using Systems.Zlink;

internal static class PerfPubSub
{
    private const string Topic = "bench";

    internal static int RunPubSub(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var sender = context.CreatePubSocket();
        using var receiver = context.CreateSubSocket();
        sender.Options.NoDrop = options.PubSubXpubNoDrop != 0;
        receiver.SetSubscription(string.Empty);
        SingleSockets.Connect(options, sender, receiver);

        int settleMs = PerfEnv.ReadNonNegative("PERF_SINGLE_PUBSUB_READY_SETTLE_MS", 1000);
        if (settleMs > 0)
        {
            using var timer = Zlink.CreateTimer();
            timer.Start(TimeSpan.FromMilliseconds(settleMs), 1);
            _ = timer.Recv();
        }

        using var received = new TopicMessage();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.PublishMeasurement(sender, Topic, payload),
            flags =>
            {
                if (!receiver.Subscribe(received, flags))
                    return null;
                if (received.RoutingId != null || received.Topic != Topic)
                    throw new InvalidOperationException("Invalid PUBSUB receive metadata.");
                return received.Parts;
            });
    }
}
