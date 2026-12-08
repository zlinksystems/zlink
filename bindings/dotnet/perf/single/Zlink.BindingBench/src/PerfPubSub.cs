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
            Thread.Sleep(settleMs);

        using var received = new TopicMessage();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.PublishMeasurement(sender, Topic, payload),
            flags => receiver.Subscribe(received, flags) ? received.Parts : null);
    }
}
