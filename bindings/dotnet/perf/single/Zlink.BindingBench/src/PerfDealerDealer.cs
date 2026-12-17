using Systems.Zlink;

internal static class PerfDealerDealer
{
    internal static int RunDealerDealer(PerfOptions options)
    {
        using var context = SingleSockets.CreateContext(options);
        using var receiver = context.CreateDealerSocket();
        using var sender = context.CreateDealerSocket();
        SingleSockets.Connect(options, receiver, sender);

        using var received = Received.Create();
        return new SingleBatch(options).RunOneWay(sender, receiver,
            payload => PerfSocketIo.SendMeasurement(sender, payload),
            flags => receiver.Recv(received, flags)
                ? SingleBatch.CheckEnvelope(received) : null);
    }
}
