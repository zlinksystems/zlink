using Systems.Zlink;

internal static class PerfDealerRouter
{
    internal static int RunDealerRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreateRouterSocket();
        using var sender = context.CreateDealerSocket();
        sender.SetRoutingId(SingleBatch.SenderId);
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, payload),
            flags => receiver.Recv(received, flags)
                ? SingleBatch.CheckEnvelope(received, SingleBatch.SenderId) : null);
    }
}
