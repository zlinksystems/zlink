using Systems.Zlink;

internal static class PerfRouterRouter
{
    internal static int RunRouterRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreateRouterSocket();
        using var sender = context.CreateRouterSocket();
        RoutingId receiverId = SingleBatch.ReceiverId;
        receiver.SetRoutingId(receiverId);
        sender.SetRoutingId(SingleBatch.SenderId);
        sender.Options.Mandatory = true;
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, receiverId, payload),
            flags => receiver.Recv(received, flags)
                ? SingleBatch.CheckEnvelope(received, SingleBatch.SenderId) : null);
    }
}
