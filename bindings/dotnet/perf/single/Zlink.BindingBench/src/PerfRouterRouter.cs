using Systems.Zlink;

internal static class PerfRouterRouter
{
    internal static int RunRouterRouter(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreateRouterSocket();
        using var sender = context.CreateRouterSocket();
        RoutingId receiverId = RoutingId.From("ROUTER1"u8);
        receiver.SetRoutingId(receiverId);
        sender.SetRoutingId(RoutingId.From("ROUTER2"u8));
        sender.Options.Mandatory = true;
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, receiverId, payload),
            flags => receiver.Recv(received, flags) ? received.Parts : null);
    }
}
