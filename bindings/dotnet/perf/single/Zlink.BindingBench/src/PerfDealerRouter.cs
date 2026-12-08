using Systems.Zlink;

internal static class PerfDealerRouter
{
    internal static int RunDealerRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreateRouterSocket();
        using var sender = context.CreateDealerSocket();
        sender.SetRoutingId(RoutingId.From("CLIENT"u8));
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, payload),
            flags => receiver.Recv(received, flags) ? received.Parts : null);
    }
}
